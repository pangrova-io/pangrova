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
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Path;
import java.util.Map;

/** Actual SDK implementation of the independent private issued APPEND/OVERWRITE role. */
@Internal
public final class IcebergSdkOriginalWriteFormat implements IcebergOriginalSdkWriteFormat {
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

    private static IcebergOutputTableHandle decode(TaskRequest request) {
        var serialized = request.getExecutionOptions().getWrite().getOutputBinding().getConnector().getOutputHandle();
        return (IcebergOutputTableHandle) new IcebergOutputHandleCodec().deserialize(serialized.getCodecVersion(),
                serialized.getPayload().toByteArray());
    }

    @Override public OriginalSdkWriteAdmission.Iceberg reopenWorker(
            TaskRequest request, SourceCatalogDeclaration declaration) {
        org.pangrova.protocol.task.CanonicalTaskRequests.validateForAdmission(request);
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
        verifyPlan(intent, declaration, authority.plan(), baseUri);
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(
                declaration, authority.plan().scope(), resolvedCatalog);
        long bounded = IcebergReservedFileIO.Limits.boundedSpool(spoolLimit, spoolLimit);
        var limits = new IcebergReservedFileIO.Limits(bounded, bounded, 1024 * 1024, 4);
        return IcebergWriteCandidate.prepare(intent, declaration, authority, baseUri, admitted,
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
            return IcebergWriteFiles.committed(intent, handle);
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Malformed original Iceberg output", invalid);
        }
    }

    @Override
    public void recoverAcknowledged(SourceCatalogDeclaration declaration, Map<String, String> resolvedCatalog,
            CatalogWriteObjectReservation.Authority authority, CatalogWriteObjectReservation original)
            throws java.io.IOException {
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(
                declaration, authority.plan().scope(), resolvedCatalog);
        IcebergReservedFileIO.recoverAcknowledged(authority, original,
                new ObjectLocation(profile, profile.prefix()), ObjectStoreProviders.openExplicit(profile));
    }
}
