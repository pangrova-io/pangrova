package org.pangrova.connector.iceberg;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.IcebergOriginalSdkWriteFormat;
import org.pangrova.protocol.catalog.IcebergOriginalWriteIntent;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.catalog.IcebergTaskReadAccess;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergCdcIssuedWrite;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.CdcWriteOperation;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Path;
import java.util.Map;
import java.util.HexFormat;
import java.util.UUID;

/** Actual SDK implementation of the independent private issued APPEND/OVERWRITE role. */
@Internal
public final class IcebergSdkOriginalWriteFormat implements IcebergOriginalSdkWriteFormat {
    @Override public IcebergCatalogPublication.Evidence reopenOriginalSdk(org.pangrova.protocol.catalog.IcebergSdkReopen.Input source,
            org.pangrova.protocol.catalog.IcebergSdkReopen.Reader reader,Runnable current)throws java.io.IOException{
        return IcebergIndependentSdkReopen.verify(source,reader,current);
    }

    @Override public long requiredWorkerHeapBytes() {
        return IcebergIssuedWorkerResources.requiredHeapBytes();
    }

    @Override public boolean supportsInitialSeed(
            org.pangrova.connector.api.metadata.table.ConnectorTableMetadata definition) {
        return IcebergInitialMetadata.supports(definition);
    }

    @Override public org.pangrova.protocol.catalog.IcebergInitialSeed initialSeed(
            SourceCatalogDeclaration declaration,
            org.pangrova.connector.api.metadata.table.ConnectorTableMetadata definition) {
        return IcebergInitialMetadata.plan(declaration, definition);
    }

    @Override public org.pangrova.protocol.catalog.IcebergInitialSeed initialSeed(
            SourceCatalogDeclaration declaration,
            org.pangrova.connector.api.metadata.table.ConnectorTableMetadata definition,
            org.pangrova.protocol.catalog.IcebergInitialSeed.RootAllocation selected) {
        return IcebergInitialMetadata.plan(declaration, definition, selected);
    }

    @Override public org.pangrova.protocol.catalog.IcebergInitialSeed reopenInitialSeed(
            SourceCatalogDeclaration declaration,
            org.pangrova.protocol.catalog.IcebergInitialSeed.RootAllocation selected,
            org.pangrova.connector.api.metadata.table.ConnectorTableMetadata authorizedDefinition,
            org.pangrova.connector.api.metadata.table.TableIdentity identity, String metadataUri, String sha256,
            byte[] exactDraft) {
        return IcebergInitialMetadata.reopen(declaration, selected, authorizedDefinition, identity,
                metadataUri, sha256, exactDraft);
    }

    @Override public void requireInitialSeed(SourceCatalogDeclaration declaration,
            org.pangrova.protocol.catalog.IcebergInitialSeed seed) {
        IcebergInitialMetadata.require(declaration, seed);
    }

    @Override public CatalogObjectMembership.ExactReceipt writeInitialSeed(SourceCatalogDeclaration declaration,
            org.pangrova.protocol.catalog.IcebergInitialSeed seed, CatalogWriteObjectReservation.Authority authority,
            Map<String, String> resolvedCatalog, Path drafts, long spoolLimit) throws java.io.IOException {
        return IcebergInitialMetadata.write(declaration, seed, authority, resolvedCatalog, drafts, spoolLimit);
    }

    @Override public void verifyInitialSeed(SourceCatalogDeclaration declaration,
            org.pangrova.protocol.catalog.IcebergInitialSeed seed, CatalogObjectMembership.ExactReceipt receipt,
            Map<String, String> resolvedCatalog) throws java.io.IOException {
        IcebergInitialMetadata.verify(declaration, seed, receipt, resolvedCatalog);
    }

    @Override public boolean recognizes(TaskRequest request) {
        if (request.getTaskKind() != TaskKind.TASK_KIND_WRITE
                || !request.getExecutionOptions().getWrite().getOutputBinding().hasConnector()) return false;
        var binding = request.getExecutionOptions().getWrite().getOutputBinding().getConnector();
        if (!"iceberg".equals(binding.getCatalog().getConnectorProvider())) return false;
        var codec = new IcebergOutputHandleCodec();
        var serialized = binding.getOutputHandle();
        if (!codec.typeUrl().equals(serialized.getTypeUrl())
                || !codec.supportsDecodeVersion(serialized.getCodecVersion())
                || !ProtocolChecksums.sha256(serialized.getPayload()).equals(serialized.getPayloadChecksum())) {
            return false;
        }
        return decode(request).requiresOriginalSdkPublication();
    }

    @Override public boolean requiresIdentityPartitionInventory(SerializedConnectorOutputHandle output) {
        var codec=new IcebergOutputHandleCodec();
        if(!codec.typeUrl().equals(output.getTypeUrl()) || !codec.supportsDecodeVersion(output.getCodecVersion())
                || !ProtocolChecksums.sha256(output.getPayload()).equals(output.getPayloadChecksum()))
            throw new IllegalArgumentException("Changed original managed Iceberg handle");
        var handle=(IcebergOutputTableHandle)codec.deserialize(output.getCodecVersion(),output.getPayload().toByteArray());
        var schema=org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory.parseSchema(handle);
        var spec=org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory.parsePartitionSpec(handle,schema);
        if(spec.isUnpartitioned()) return false;
        if(handle.requiresOriginalSdkPublication() || handle.formatVersion()!=2 || !IcebergOutputTableHandle.MODE_INSERT.equals(handle.writeMode()))
            throw new IllegalArgumentException("Not a foreground managed Iceberg APPEND");
        IcebergIdentityAppendLayout.of(schema,spec);
        return true;
    }

    @Override public java.util.Optional<org.pangrova.protocol.catalog.IcebergIdentityAppendRoster>
            managedIdentityAppend(TaskRequest original) {
        var handle = decode(original);
        var schema = org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory.parseSchema(handle);
        var spec = org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory.parsePartitionSpec(handle,schema);
        if (spec.isUnpartitioned()) return java.util.Optional.empty();
        if (handle.formatVersion() != 2 || handle.requiresOriginalSdkPublication()
                || !IcebergOutputTableHandle.MODE_INSERT.equals(handle.writeMode())) {
            throw new SecurityException("Partitioned foreground write requires its exact original managed INSERT");
        }
        IcebergIssuedPageSink.requireNetworkHandle(
                original.getExecutionOptions().getWrite().getOutputBinding().getConnector(),handle);
        return java.util.Optional.of(IcebergIdentityAppendLayout.of(schema,spec).select(original));
    }

    private static IcebergOutputTableHandle decode(TaskRequest request) {
        var serialized = request.getExecutionOptions().getWrite().getOutputBinding().getConnector().getOutputHandle();
        return (IcebergOutputTableHandle) new IcebergOutputHandleCodec().deserialize(serialized.getCodecVersion(),
                serialized.getPayload().toByteArray());
    }

    @Override public OriginalSdkWriteAdmission.Iceberg reopenWorker(
            TaskRequest request, SourceCatalogDeclaration declaration) {
        org.pangrova.protocol.catalog.CanonicalTaskRequests.validateForAdmission(request);
        if (!recognizes(request)) throw new IllegalArgumentException("Expected exact original Iceberg SDK output");
        var handle = decode(request);
        return new OriginalSdkWriteAdmission.Iceberg(IcebergIssuedPageSink.allocate(request, declaration, handle));
    }

    @Override public WorkerResources workerResources(TaskRequest request, SourceCatalogDeclaration declaration,
            Map<String, String> resolvedCatalog, ConnectorSession session, IcebergTaskReadAccess authority,
            Path drafts, long spoolLimit) {
        var allocation = reopenWorker(request, declaration);
        var handle = decode(request);
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(
                declaration, allocation.allocation().scope(), resolvedCatalog);
        var resource = new IcebergIssuedWorkerResources(request, allocation, handle, session, authority,
                new ObjectLocation(profile, profile.prefix()), drafts, spoolLimit);
        return new WorkerResources(handle, new IcebergOutputHandleCodec().writeColumnNames(handle), resource);
    }

    @Override public boolean recognizesCdc(TaskRequest request) {
        if (request.getTaskKind() != TaskKind.TASK_KIND_CDC_INGEST
                || !request.getCdcIngest().getWrite().hasConnector()
                || request.getCdcIngest().hasRealtimeOutput()) return false;
        var binding = request.getCdcIngest().getWrite().getConnector();
        if (!"iceberg".equals(binding.getCatalog().getConnectorProvider())) return false;
        var codec = new IcebergOutputHandleCodec();
        var wire = binding.getOutputHandle();
        if (!codec.typeUrl().equals(wire.getTypeUrl()) || !codec.supportsDecodeVersion(wire.getCodecVersion())
                || !ProtocolChecksums.sha256(wire.getPayload()).equals(wire.getPayloadChecksum())) return false;
        var handle = decodeCdc(wire);
        var mode = IcebergCdcIssuedWrite.isAppendOnly(request.getCdcIngest())
                ? IcebergOutputTableHandle.MODE_INSERT : IcebergOutputTableHandle.MODE_MERGE;
        return handle.requiresOriginalSdkPublication() && mode.equals(handle.writeMode());
    }

    private static IcebergOutputTableHandle decodeCdc(SerializedConnectorOutputHandle wire) {
        return (IcebergOutputTableHandle) new IcebergOutputHandleCodec().deserialize(
                wire.getCodecVersion(), wire.getPayload().toByteArray());
    }

    @Override public OriginalSdkWriteAdmission.IcebergCdc reopenCdcWorker(
            TaskRequest request, SourceCatalogDeclaration declaration) {
        org.pangrova.protocol.catalog.CanonicalTaskRequests.validateForAdmission(request);
        if (!recognizesCdc(request)) throw new IllegalArgumentException("Expected exact original Iceberg CDC output");
        var source = request.getCdcIngest();
        var binding = source.getWrite().getConnector();
        var handle = decodeCdc(binding.getOutputHandle());
        boolean appendOnly = IcebergCdcIssuedWrite.isAppendOnly(source);
        if (source.getRangesCount() != 1 || source.getBaseSnapshotId() != handle.baseSnapshotId()
                || (!appendOnly && source.getAllowedOperationsList().stream().noneMatch(op ->
                        op == CdcWriteOperation.CDC_WRITE_OPERATION_DELETE
                                || op == CdcWriteOperation.CDC_WRITE_OPERATION_UPDATE))
                || org.apache.iceberg.PartitionSpecParser.fromJson(
                        org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory.parseSchema(handle),
                        handle.partitionSpecJson()).isPartitioned()) {
            throw new IllegalArgumentException("Original Iceberg CDC requires one exact unpartitioned mutation range");
        }
        IcebergIssuedPageSink.requireNetworkHandle(binding, handle);
        IcebergIssuedPageSink.requireNetworkDeployment(declaration, binding.getCatalog());
        var location = IcebergReservedWritePlan.location(declaration, handle.tableLocation());
        var original = new IcebergIssuedWrite(CanonicalTaskAdmissionSeals.create(request), declaration.deployment(),
                request.getSecurity().getTenantId(), handle.schemaName(), handle.tableName(),
                UUID.fromString(handle.tableUuid()), handle.baseSnapshotId(), location.profile().type(),
                new CatalogObjectMembership.Scope(location.revisionScopeSha256(), handle.tableLocation()),
                HexFormat.of().formatHex(binding.getOutputHandle().getPayloadChecksum().getDigest().toByteArray()));
        return new OriginalSdkWriteAdmission.IcebergCdc(IcebergCdcIssuedWrite.forTask(original, request));
    }

    @Override public WorkerResources cdcWorkerResources(TaskRequest request, SourceCatalogDeclaration declaration,
            Map<String, String> resolvedCatalog, ConnectorSession session, IcebergTaskReadAccess authority,
            Path drafts, long spoolLimit) {
        var original = reopenCdcWorker(request, declaration);
        var handle = decodeCdc(request.getCdcIngest().getWrite().getConnector().getOutputHandle());
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(
                declaration, original.allocation().scope(), resolvedCatalog);
        var resources = new IcebergCdcWorkerResources(request, original, handle, session, authority,
                new ObjectLocation(profile, profile.prefix()), drafts, spoolLimit);
        return new WorkerResources(handle, new IcebergOutputHandleCodec().writeColumnNames(handle), resources);
    }

    @Override
    public void verifyElectedAppendObjects(IcebergOriginalWriteIntent intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan, Map<String, CatalogObjectMembership.Receipt> elected,
            Map<String, String> resolvedCatalog, Runnable requireCurrent) throws java.io.IOException {
        verifyPlan(intent,declaration,plan,null);
        verifyElectedAppendObjectsExact(intent,declaration,plan,elected,resolvedCatalog,requireCurrent);
    }

    private void verifyElectedAppendObjectsExact(IcebergOriginalWriteIntent intent,SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan,Map<String,CatalogObjectMembership.Receipt> elected,
            Map<String,String> resolvedCatalog,Runnable requireCurrent) throws java.io.IOException {
        requireCurrent.run();
        // The original signed journal and output handle both bind the same parent. A positive
        // parent is valid for APPEND; zero (or an arbitrary negative id) is never a parent.
        if (plan.baseSnapshot() != intent.baseSnapshotId() || (plan.baseSnapshot() != -1 && plan.baseSnapshot() <= 0)
                || !"INSERT".equals(intent.writeMode()) || intent.cdcSource() != null
                || intent.copyFile() != null || intent.authorizationReceipt().declaration().hasGeneratedColumns()) {
            throw new IllegalArgumentException("Not an original Iceberg APPEND at the admitted parent");
        }
        var actual = org.pangrova.protocol.catalog.IcebergAppendWinner.receipts(plan,
                org.pangrova.protocol.catalog.IcebergIssuedWrite.originalOutputHandleSha256(intent.writeOutputBinding()),
                intent.fragments());
        if (!actual.equals(elected)) throw new IllegalArgumentException("Foreign or missing elected Worker object");
        if (actual.isEmpty()) return;
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(declaration, plan.scope(), resolvedCatalog);
        var location = new org.pangrova.filesystem.api.object.ObjectLocation(profile, profile.prefix());
        var revisions = IcebergPublicationProof.revisions(plan, actual);
        byte[] buffer = new byte[64 * 1024];
        try (var io = IcebergRetainedFileIO.open(plan.scope().tableRoot(), location, ObjectStoreProviders.openExplicit(profile),
                revisions, 4 * 1024 * 1024, 1, requireCurrent)) {
            for (var receipt : actual.values()) {
                requireCurrent.run();
                // Allocation and original format-specific content identity were checked before this I/O.
                // Recheck exact provider/version/length on open and each bounded historical range.
                try (var original = io.newInputFile(receipt.uri(), receipt.bytes()).newStream()) {
                    var sha = org.pangrova.common.crypto.Sha256Digests.sha256();
                    long remaining = receipt.bytes();
                    while (remaining > 0) {
                        int count = original.read(buffer, 0, (int) Math.min(remaining, buffer.length));
                        if (count <= 0) throw new java.io.EOFException("Truncated Iceberg Worker object");
                        sha.update(buffer, 0, count);
                        remaining -= count;
                    }
                    if (original.read() != -1 || !org.pangrova.common.crypto.Sha256Digests.equalSha256(
                            java.util.HexFormat.of().formatHex(sha.digest()),receipt.sha256())) {
                        throw new java.io.IOException("Original Iceberg Worker bytes differ from the elected receipt");
                    }
                }
            }
        }
        requireCurrent.run();
    }

    @Override public void verifyEmptyAppend(IcebergOriginalWriteIntent intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan) {
        verifyPlan(intent, declaration, plan, null);
        IcebergWriteFiles.requireEmptyAppend(intent,
                IcebergReservedWritePlan.verifiedHandle(intent, declaration, plan));
    }

    @Override public void verifyEmptyCdc(IcebergOriginalWriteIntent intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan) {
        IcebergReservedWritePlan.verify(intent, declaration, plan, null);
        IcebergCdcWriteFiles.requireEmpty(intent, IcebergReservedWritePlan.verifiedHandle(intent, declaration, plan));
    }

    @Override
    public void verifyPlan(IcebergOriginalWriteIntent intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan, String objectUri) {
        IcebergReservedWritePlan.verify(intent, declaration, plan, objectUri);
        if (!IcebergReservedWritePlan.verifiedHandle(intent, declaration, plan).requiresOriginalSdkPublication()) {
            throw new IllegalArgumentException("Explicit Iceberg original publication requires its typed output");
        }
    }

    @Override
    public IcebergCatalogPublication.Request prepare(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration, CatalogWriteObjectReservation.Authority authority, String baseUri,
            Map<String, CatalogObjectMembership.Receipt> admitted, Map<String, String> resolvedCatalog,
            Path drafts, long spoolLimit) throws java.io.IOException {
        var ledger = new IcebergReservedObjectWriter.BoundLedger(authority);
        verifyPlan(intent, declaration, ledger.plan(), baseUri);
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(
                declaration, ledger.plan().scope(), resolvedCatalog);
        long bounded = IcebergReservedFileIO.Limits.boundedSpool(spoolLimit, spoolLimit);
        var limits = new IcebergReservedFileIO.Limits(bounded, bounded, 1024 * 1024, 4);
        return IcebergWriteCandidate.prepareBound(intent, declaration, ledger, baseUri, admitted,
                ObjectStoreProviders.openExplicit(profile), drafts, limits);
    }

    @Override
    public IcebergCatalogPublication.Evidence verifyPublication(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration, CatalogWriteObjectReservation.Plan plan,
            IcebergCatalogPublication.Request request, Map<String, CatalogObjectMembership.Receipt> admitted,
            Map<String, String> resolvedCatalog) throws java.io.IOException {
        verifyPlan(intent, declaration, plan, request.metadataUri());
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(declaration, plan.scope(), resolvedCatalog);
        return IcebergPublicationProof.verify(intent, declaration, plan, request, admitted,
                ObjectStoreProviders.openExplicit(profile));
    }

    /** Private physical identity is only a guard. The actual allowed SDK I/O is the same original native
     * slot authority held by the caller, never a schema-derived authorization. */
    static void requirePrivateHandle(IcebergOriginalWriteIntent intent,SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan,String uri) {
        IcebergReservedWritePlan.verify(intent,declaration,plan,uri);
        var handle=IcebergReservedWritePlan.verifiedHandle(intent,declaration,plan);
        if(handle.requiresOriginalSdkPublication() || !plan.schema().equals("__pangrova_materializations")
                ||!plan.table().equals(org.pangrova.protocol.catalog.MaterializationTaskContract.candidate(intent.queryId()))
                ||!plan.controlTableId().equals(plan.tableUuid())||plan.baseSnapshot()!=-1||!"INSERT".equals(intent.writeMode())
                ||intent.copyFile()!=null||intent.cdcSource()!=null||intent.authorizationReceipt().declaration().hasGeneratedColumns()
                ||intent.fragments().size()!=1||(!org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt.isEnvelope(intent.fragments().get(0))
                    && !org.pangrova.protocol.catalog.IcebergEmptyAppendReceipt.isEnvelope(intent.fragments().get(0)))){
            throw new SecurityException("Not an original frozen private materialization writer");
        }
    }

    @Override public void verifyPrivateMaterializationPlan(IcebergOriginalWriteIntent intent,SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan,String uri){
        requirePrivateHandle(intent,declaration,plan,uri);
    }

    @Override public void verifyPrivateMaterializationWinners(IcebergOriginalWriteIntent intent,SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan,Map<String,CatalogObjectMembership.Receipt> elected,
            Map<String,String> resolvedCatalog,Runnable requireCurrent) throws java.io.IOException {
        requirePrivateHandle(intent,declaration,plan,null);
        requireCurrent.run();
        if(elected.isEmpty())IcebergWriteFiles.requireEmptyAppend(intent,IcebergReservedWritePlan.verifiedHandle(intent,declaration,plan));
        verifyElectedAppendObjectsExact(intent,declaration,plan,elected,resolvedCatalog,requireCurrent);
        requireCurrent.run();
    }

    @Override public IcebergCatalogPublication.Request preparePrivateMaterialization(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration,CatalogWriteObjectReservation.Authority authority,String base,
            Map<String,CatalogObjectMembership.Receipt> admitted,Map<String,String> resolvedCatalog,Path drafts,long spoolLimit)
            throws java.io.IOException{
        var ledger=new IcebergReservedObjectWriter.BoundLedger(authority);
        requirePrivateHandle(intent,declaration,ledger.plan(),base);
        var profile=IcebergReservedWritePlan.resolvedCompactionProfile(declaration,ledger.plan().scope(),resolvedCatalog);
        long bounded=IcebergReservedFileIO.Limits.boundedSpool(spoolLimit,spoolLimit);
        var limits=new IcebergReservedFileIO.Limits(bounded,bounded,1024*1024,4);
        return IcebergWriteCandidate.prepareBound(intent,declaration,ledger,base,admitted,ObjectStoreProviders.openExplicit(profile),drafts,limits,true);
    }

    @Override public IcebergCatalogPublication.Evidence verifyPrivateMaterialization(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration,CatalogWriteObjectReservation.Plan plan,IcebergCatalogPublication.Request request,
            Map<String,CatalogObjectMembership.Receipt> admitted,Map<String,String> resolvedCatalog) throws java.io.IOException {
        requirePrivateHandle(intent,declaration,plan,request.metadataUri());
        var profile=IcebergReservedWritePlan.resolvedCompactionProfile(declaration,plan.scope(),resolvedCatalog);
        return IcebergPublicationProof.verify(intent,declaration,plan,request,admitted,ObjectStoreProviders.openExplicit(profile),true);
    }

    @Override public org.pangrova.connector.api.write.CommittedWrite committedPrivateMaterialization(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration,CatalogWriteObjectReservation.Plan plan){
        requirePrivateHandle(intent,declaration,plan,null);
        return IcebergWriteFiles.committed(intent,IcebergReservedWritePlan.verifiedHandle(intent,declaration,plan));
    }

    @Override
    public org.pangrova.connector.api.write.CommittedWrite committedWrite(IcebergOriginalWriteIntent intent) {
        try {
            var output = org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(intent.writeOutputBinding())
                    .getConnector().getOutputHandle();
            var codec = new IcebergOutputHandleCodec();
            if (!codec.typeUrl().equals(output.getTypeUrl())
                    || !ProtocolChecksums.sha256(output.getPayload()).equals(output.getPayloadChecksum())) {
                throw new IllegalArgumentException("Accepted original Iceberg handle differs");
            }
            var handle = (IcebergOutputTableHandle) codec.deserialize(
                    output.getCodecVersion(), output.getPayload().toByteArray());
            if (!handle.requiresOriginalSdkPublication()) {
                throw new IllegalArgumentException("Expected accepted original Iceberg output");
            }
            return intent.cdcSource() == null ? IcebergWriteFiles.committed(intent, handle)
                    : IcebergCdcWriteFiles.committed(intent, handle);
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Malformed original Iceberg output", invalid);
        }
    }

    @Override
    public void recoverAcknowledged(SourceCatalogDeclaration declaration, Map<String, String> resolvedCatalog,
            CatalogWriteObjectReservation.Authority authority, CatalogWriteObjectReservation original)
            throws java.io.IOException {
        IcebergReservedWritePlan.requireDeployment(declaration, original.plan());
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(
                declaration, original.plan().scope(), resolvedCatalog);
        IcebergReservedFileIO.recoverAcknowledged(authority, original,
                new ObjectLocation(profile, profile.prefix()), ObjectStoreProviders.openExplicit(profile));
    }
}
