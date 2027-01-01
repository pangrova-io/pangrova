package org.pangrova.protocol.catalog;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExternalLanceReadRegistration;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LanceExternalManifestObservationResult;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.net.URI;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/** One independently signed V241 observation. This is neither a managed publication nor a write capability. */
@Internal
public record ExternalLanceReadQualification(Inventory inventory, WorkerExecutionIdentity worker,
        String closureSha256, String nativeInventorySha256) {
    private static final HexFormat HEX = HexFormat.of();
    private static final long MAX_ROWS = 1_048_576;
    private static final long EXCLUSIVE_PARTITION_LIMIT = 0xffff_ffffL;
    private static final int MAX_COLUMNS = 256;
    private static final int MAX_MEMBERS = 3;
    private static final int SHA256_BYTES = 32;
    private static final int PREFIX_BYTES = 2 * SHA256_BYTES + 2 * Long.BYTES;
    private static final int SELECTION_BYTES = Long.BYTES + SHA256_BYTES;
    private static final int MAX_REPORT_BYTES = 1024 * 1024;

    /** The registration, immutable evidence and original SDK metadata are independently verified on both roles. */
    public record Inventory(SourceCatalogDeployment deployment, String catalogSha256, String externalRoot,
            ExternalSourceRegistration registration, String evidenceSha256, List<Receipt> objects) {
        public Inventory {
            objects = List.copyOf(objects);
            if (!Sha256Digests.isSha256Hex(catalogSha256) || !Sha256Digests.isSha256Hex(evidenceSha256)
                    || deployment.revision() != registration.originRevision()
                    || !registration.registrationId().matches("[A-Za-z0-9_-]{1,128}")
                    || objects.size() < 2 || objects.size() > MAX_MEMBERS) {
                throw invalid();
            }
            String root = registration.datasetUri();
            StorageObjectScope.contained("oss", externalRoot, root);
            var declared = observation(registration);
            var scope = objects.get(0).namespaceId();
            if (!Sha256Digests.isSha256Hex(scope)
                    || declared.getRequiredRelativePathsCount() != objects.size()) {
                throw invalid();
            }
            for (int index = 0; index < objects.size(); index++) {
                var member = objects.get(index);
                String path = declared.getRequiredRelativePaths(index);
                StorageObjectScope.object("oss", root, member.uri());
                if (!member.uri().equals(root + "/" + path) || !member.namespaceId().equals(scope)
                        || member.bytes() <= 0
                        || (index > 0 && member.uri().compareTo(objects.get(index - 1).uri()) <= 0)
                        || (path.equals(declared.getManifestRelativePath())
                                && (!member.sha256().equals(HEX.formatHex(registration.manifestSha256()))
                                    || member.bytes() > LanceExternalManifestCodec.MAX_MANIFEST_BYTES))) {
                    throw invalid();
                }
                exact(member);
            }
        }

        public QualifiedTableName table() {
            return new QualifiedTableName(deployment.catalog(), registration.key().table().schema(),
                    registration.key().table().table());
        }

        public String registrationSha256() { return Sha256Digests.sha256Hex(registration.payload()); }

        private Receipt member(String relative) {
            return objects.stream().filter(row -> row.uri().equals(registration.datasetUri() + "/" + relative))
                    .findFirst().orElseThrow(ExternalLanceReadQualification::invalid);
        }
    }

    public record Report(Inventory inventory, String domain, String incarnation) {}

    public ExternalLanceReadQualification {
        Objects.requireNonNull(inventory);
        Objects.requireNonNull(worker);
        if (!Sha256Digests.isSha256Hex(closureSha256) || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
            throw invalid();
        }
    }

    /** Opens only the exact signed report already verified against the running artifacts. */
    public static ExternalLanceReadQualification decode(byte[] report, Set<String> cohorts,
            String expected, String nativeInventory) {
        if (report.length > MAX_REPORT_BYTES || !Sha256Digests.matchesSha256(report, expected)
                || !cohorts.equals(Set.of("LANCE:EXTERNAL_V241_READ_V1:" + expected))) {
            throw invalid();
        }
        try {
            var body = JsonMapperFactory.create().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).readValue(report, Report.class);
            return new ExternalLanceReadQualification(body.inventory(),
                    new WorkerExecutionIdentity(body.domain(), body.incarnation()), expected, nativeInventory);
        } catch (IOException failure) {
            throw new IllegalArgumentException("Invalid external Lance read report", failure);
        }
    }

    public boolean inventoryMatches(CapabilityInventory actual) {
        return actual != null && CanonicalProtocolIdentity.current().equals(actual.getProtocol())
                && Sha256Digests.matchesSha256(actual.toByteArray(), nativeInventorySha256);
    }

    /** Returns the SDK declaration, including the original field IDs. */
    public LanceExternalManifestObservationResult declaration() { return observation(inventory.registration()); }

    private static LanceExternalManifestObservationResult observation(ExternalSourceRegistration original) {
        try {
            var result = LanceExternalManifestObservationResult.parseFrom(original.payload());
            var declared = result.getReadDeclaration();
            String path = result.getManifestRelativePath();
            if (!Arrays.equals(original.payload(), result.toByteArray()) || !result.getUnknownFields().asMap().isEmpty()
                    || result.getVersion() != original.version() || result.getRowCount() <= 0
                    || result.getRowCount() > MAX_ROWS || declared.getPartitionId() < 0
                    || declared.getPartitionId() >= EXCLUSIVE_PARTITION_LIMIT
                    || !declared.getUnknownFields().asMap().isEmpty()
                    || declared.getFieldsCount() < 1 || declared.getFieldsCount() > MAX_COLUMNS
                    || !declared.getDataRelativePath().startsWith("data/")
                    || !declared.getDataRelativePath().endsWith(".lance")
                    || !(path.equals(LanceExternalManifestCodec.manifestPath(original.version(), true))
                        || path.equals(LanceExternalManifestCodec.manifestPath(original.version(), false)))
                    || !result.getRequiredRelativePathsList().contains(path)
                    || !result.getRequiredRelativePathsList().contains(declared.getDataRelativePath())
                    || result.getRequiredRelativePathsList().stream().anyMatch(member -> !member.equals(path)
                            && !member.equals(declared.getDataRelativePath()) && !member.startsWith("_transactions/"))
                    || !NativeDatasetReadReceiptCodec.digest(result.getManifestSha256())
                            .equals(HEX.formatHex(original.manifestSha256()))
                    || !NativeDatasetReadReceiptCodec.digest(result.getPhysicalSchemaSha256())
                            .equals(HEX.formatHex(original.schemaSha256()))) {
                throw invalid();
            }
            var names = new HashSet<String>();
            var ids = new HashSet<Integer>();
            for (var field : declared.getFieldsList()) {
                if (!field.getUnknownFields().asMap().isEmpty() || field.getFieldId() < 0
                        || !ids.add(field.getFieldId())
                        || !field.getName().matches("[A-Za-z_][A-Za-z0-9_]{0,127}")
                        || !names.add(field.getName().toLowerCase(Locale.ROOT))
                        || !Set.of("INTEGER", "BIGINT", "BOOLEAN", "DOUBLE", "VARCHAR").contains(field.getSqlType())) {
                    throw invalid();
                }
            }
            return result;
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Invalid SDK observation", failure);
        }
    }

    private static ExactReceipt exact(Receipt member) {
        var revision = new ExactObjectRevision(StorageType.OSS, member.namespaceId(),
                URI.create(member.uri()).getRawPath().substring(1), member.version(), member.bytes());
        return new ExactReceipt(member.uri(), revision, member.sha256());
    }

    private static ByteString bytes(String digest) { return ByteString.copyFrom(HEX.parseHex(digest)); }

    /** Rebuild the only allowed original partition from the signed SDK declaration and exact V241 members. */
    public DataSplit split(CatalogExecutionBinding catalog) {
        var observation = declaration();
        var declared = observation.getReadDeclaration();
        var row = inventory.registration();
        var deployment = inventory.deployment();
        if (!Sha256Digests.matchesSha256(catalog.toByteArray(), inventory.catalogSha256())
                || !"lance".equals(catalog.getConnectorProvider())
                || !deployment.catalog().equals(catalog.getCatalogName())
                || !deployment.incarnation().equals(catalog.getCatalogIncarnationId())
                || deployment.revision() != catalog.getCatalogRevision()) {
            throw invalid();
        }
        var root = row.datasetUri();
        var manifest = inventory.member(observation.getManifestRelativePath());
        var data = inventory.member(declared.getDataRelativePath());
        var scope = new CatalogObjectMembership.Scope(data.namespaceId(), root);
        var digest = CatalogObjectMembership.retained(scope, List.of(data).iterator()).digest(scope);
        var checksum = NativeDatasetReadReceiptCodec.checksum(digest);
        var receipts = LancePartitionReadReceipts.newBuilder()
                .setManifest(NativeDatasetReadReceiptCodec.encodeObject(root, exact(manifest)))
                .addObjects(NativeDatasetReadReceiptCodec.encodeObject(root, exact(data)))
                .setCompleteDataObjects(1).setCompleteMembershipSha256(checksum).setSelectedMembershipSha256(checksum);
        var marker = ExternalLanceReadRegistration.newBuilder().setCatalog(catalog).setTenantId(row.key().tenant())
                .setExternalRoot(inventory.externalRoot()).setDatasetUri(root).setVersion(row.version())
                .setRegistrationId(row.registrationId()).setRegistrationSha256(bytes(inventory.registrationSha256()))
                .setEvidenceSha256(bytes(inventory.evidenceSha256())).setClosureSha256(bytes(closureSha256))
                .setExactRevisionScopeSha256(bytes(data.namespaceId()));
        var partition = ScanPartitionDetail.newBuilder().setExternalLance(marker).setExactReadReceipts(receipts)
                .setPhysicalRows(observation.getRowCount()).setVisibleRows(observation.getRowCount())
                .setPartitionId(declared.getPartitionId()).setManifestSha256(observation.getManifestSha256())
                .setPhysicalSchemaSha256(observation.getPhysicalSchemaSha256());
        String id = row.registrationId() + ":" + row.version() + ":" + declared.getPartitionId();
        String name = inventory.table().toString();
        String version = Long.toString(row.version());
        return DataSplit.newBuilder().setConnectorId("lance").setSourceId(name).setSourceSnapshot(version)
                .setDataObjectId(id).setOpaqueLocation(root).setCatalog(catalog)
                .setSplitId(DataSplitProtoCodec.stableSplitId("lance", name, version, id, root, 0, 0))
                .setFileDetail(FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                        .setScanPartition(partition)).build();
    }

    /** Both original endpoints compute this prefix before the signed selection is sent to Meta. */
    public static ByteString approvalPrefix(TaskRequest task) {
        var split = requireShape(task);
        var id = split.getFileDetail().getScanPartition().getExternalLance().getRegistrationId();
        var uuid = java.util.UUID.fromString(id);
        if (!uuid.toString().equals(id) || uuid.equals(new java.util.UUID(0, 0))) throw invalid();
        var frame = java.nio.ByteBuffer.allocate(PREFIX_BYTES);
        frame.put(Sha256Digests.sha256().digest(task.getSubstraitPlan().toByteArray()));
        frame.put(Sha256Digests.sha256().digest(split.toByteArray()));
        frame.putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits());
        return SubmitTaskRequest.EXTERNAL_LANCE_READ_PREFIX.concat(ByteString.copyFrom(frame.array()));
    }

    /** Require the detached role and original request before consulting Worker execution authority. */
    public static TaskAdmissionSealRequest requireApproval(TaskRequest task, ByteString approval) {
        var prefix = approvalPrefix(task);
        if (!approval.startsWith(prefix) || approval.size() <= prefix.size() + SELECTION_BYTES
                || approval.size() > SubmitTaskRequest.MAX_READ_APPROVAL_BYTES) throw invalid();
        var seal = CanonicalTaskAdmissionSeals.create(task);
        CanonicalTaskAdmissionSeals.validate(seal, seal.getAttempt().getTaskId());
        return seal;
    }

    public static boolean isCandidate(DataSplit split) {
        return split.getFileDetail().getScanPartition().hasExternalLance();
    }

    /** Bind only columns actually projected by the final ReadRel. */
    public static DataSplit project(DataSplit source, ByteString plan) {
        try {
            var columns = NativeDatasetReadPlanCodec.physicalProjection(SubstraitPlanCodec.parse(plan))
                    .requireHistorySource(source.getSourceId(), source.getCatalog());
            var split = source.toBuilder();
            split.getFileDetailBuilder().getScanPartitionBuilder().getExactReadReceiptsBuilder()
                    .clearPhysicalProjection().addAllPhysicalProjection(columns);
            return split.build();
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Malformed external Lance read plan", failure);
        }
    }

    /** No write authority, retained Dataset task, alternate provider or second source is admitted. */
    public static DataSplit requireShape(TaskRequest task) {
        if (task.getTaskKind() != TaskKind.TASK_KIND_READ || task.getSplitsCount() != 1
                || task.hasWorkerLocalCopyInput() || task.hasCopySourceStagingCommandSha256()
                || task.hasCdcIngest() || task.hasCompactionStage() || task.getExecutionOptions().hasWrite()
                || task.getOperatorBindingsCount() != 0 || task.getResourceGrant().getNativeMemoryBytes() <= 0
                || task.getResourceGrant().getObjectStoreWriteBytes() != 0
                || task.getSecurity().getTenantId().isBlank() || task.getSecurity().getPrincipal().isBlank()) {
            throw invalid();
        }
        var split = task.getSplits(0);
        var partition = split.getFileDetail().getScanPartition();
        var receipts = partition.getExactReadReceipts();
        var original = partition.getExternalLance();
        if (!isCandidate(split) || partition.hasAcceptedSnapshot() || !split.hasCatalog()
                || !"lance".equals(split.getConnectorId()) || !"lance".equals(split.getCatalog().getConnectorProvider())
                || !split.getCatalog().equals(original.getCatalog())
                || !split.getOpaqueLocation().equals(original.getDatasetUri())
                || !original.getTenantId().equals(task.getSecurity().getTenantId())
                || !split.getSourceSnapshot().equals(Long.toString(original.getVersion()))
                || split.getFileDetail().getFileFormat() != FileFormat.FILE_FORMAT_LANCE
                || split.getLength() != 0 || split.getStartOffset() != 0 || split.getPartitionValuesCount() != 0
                || receipts.getObjectsCount() != 1 || receipts.getCompleteDataObjects() != 1
                || !project(split, task.getSubstraitPlan()).equals(split)) {
            throw invalid();
        }
        DataSplitProtoCodec.requireStableSplitId(split);
        var manifest = NativeDatasetReadReceiptCodec.decodeObject(original.getDatasetUri(), receipts.getManifest());
        var data = NativeDatasetReadReceiptCodec.decodeObject(original.getDatasetUri(), receipts.getObjects(0));
        if (manifest.revision().provider() != StorageType.OSS || data.revision().provider() != StorageType.OSS
                || Math.addExact(manifest.revision().sizeBytes(), data.revision().sizeBytes())
                        > task.getResourceGrant().getObjectStoreReadBytes()) {
            throw invalid();
        }
        return split;
    }

    /** Require byte-identical original registration, receipts, catalog, projection and incarnation. */
    public DataSplit requireTask(TaskRequest task, WorkerExecutionIdentity current) {
        var source = requireShape(task);
        if (!worker.equals(current) || !worker.toProto().equals(task.getAttempt().getWorkerExecutionIdentity())
                || !source.equals(project(split(source.getCatalog()), task.getSubstraitPlan()))) {
            throw invalid();
        }
        var fields = declaration().getReadDeclaration().getFieldsList();
        var receipts = source.getFileDetail().getScanPartition().getExactReadReceipts();
        for (var column : receipts.getPhysicalProjectionList()) {
            if (fields.stream().noneMatch(field -> field.getName().equals(column))) throw invalid();
        }
        return source;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Expected independently enrolled original external Lance OSS read");
    }
}
