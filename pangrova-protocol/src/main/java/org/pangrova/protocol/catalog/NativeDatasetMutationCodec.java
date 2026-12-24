package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceAddNullableField;
import org.pangrova.protocol.v2.LanceDropField;
import org.pangrova.protocol.v2.LanceMutationCandidate;
import org.pangrova.protocol.v2.LanceMutationIntent;
import org.pangrova.protocol.v2.LanceMutationSource;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceRenameField;
import org.pangrova.protocol.v2.PrepareRowDeleteRequest;
import org.pangrova.protocol.v2.PrepareRowDeleteResult;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionResult;
import org.pangrova.protocol.v2.SchemaEvolutionOperation;
import org.pangrova.protocol.v2.SecurityContext;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.Channels;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Private retained SDK mutation contract; consistency is not publication or authorization evidence. */
public final class NativeDatasetMutationCodec {
    public static final long MAX_METADATA_BYTES = 8L * 1024 * 1024;
    public static final long MAX_PHYSICAL_ROWS = 4096;
    public static final long MAX_DECODED_BYTES = 64L * 1024 * 1024;
    static final int MAX_REWRITE_BYTES = 512 * 1024;
    public static final long MAX_CANDIDATE_BYTES = 8L * 1024 * 1024;

    private NativeDatasetMutationCodec() {}

    /** Hydrate the complete receipt inventory only when the bounded initial cohort admits it. */
    public static LanceMutationSource bind(AcceptedSourceSnapshot snapshot, CatalogExecutionBinding catalog,
            SourceExactClosureAuthority authority, LanceMutationIntent intent) {
        return bind(snapshot, catalog, completeReceipts(snapshot, authority), intent);
    }

    /** Read-only predicate selection has no publication intent or invocation permit. */
    public static LancePartitionReadReceipts completeReceipts(AcceptedSourceSnapshot snapshot,
            SourceExactClosureAuthority authority) {
        var closure = authority.acceptedExactClosure(snapshot).orElseThrow(() ->
                new IllegalStateException("Mutation requires its original durable source receipt inventory"));
        closure.requireLegacy();
        if (!closure.publication().equals(SourceRetentionIdentity.from(snapshot))
                || closure.dataObjects() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
            throw new IllegalArgumentException("Mutation requires a complete bounded accepted source");
        }
        var receipts = new ArrayList<ExactReceipt>();
        authority.visitAcceptedExactMembers(snapshot, receipt -> {
            if (receipts.size() >= closure.dataObjects()) {
                throw new IllegalArgumentException("Mutation inventory exceeds its original member count");
            }
            receipts.add(receipt);
        });
        return completeReceipts(snapshot, closure, receipts);
    }

    static LanceMutationSource bind(AcceptedSourceSnapshot snapshot, CatalogExecutionBinding catalog,
            AcceptedSourceClosure closure, List<ExactReceipt> objects, LanceMutationIntent intent) {
        return bind(snapshot, catalog, completeReceipts(snapshot, closure, objects), intent);
    }

    private static LancePartitionReadReceipts completeReceipts(AcceptedSourceSnapshot snapshot,
            AcceptedSourceClosure closure, List<ExactReceipt> objects) {
        if (!closure.publication().equals(SourceRetentionIdentity.from(snapshot))
                || objects.size() != closure.dataObjects()
                || objects.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
            throw new IllegalArgumentException("Mutation requires a complete bounded accepted source");
        }
        var receipts = LancePartitionReadReceipts.newBuilder()
                .setManifest(NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), closure.manifest()))
                .setCompleteDataObjects(closure.dataObjects())
                .setCompleteMembershipSha256(NativeDatasetReadReceiptCodec.checksum(closure.dataMembershipSha256()))
                .setSelectedMembershipSha256(NativeDatasetReadReceiptCodec.checksum(closure.dataMembershipSha256()));
        objects.forEach(object -> receipts.addObjects(
                NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), object)));
        return receipts.build();
    }

    private static LanceMutationSource bind(AcceptedSourceSnapshot snapshot, CatalogExecutionBinding catalog,
            LancePartitionReadReceipts receipts, LanceMutationIntent intent) {
        var source = LanceMutationSource.newBuilder().setAcceptedSnapshot(SourceSnapshotCodec.encode(snapshot, catalog))
                .setExactReceipts(receipts).setIntent(intent).setMetadataBudgetBytes(MAX_METADATA_BYTES)
                .setPhysicalRowBudget(MAX_PHYSICAL_ROWS).setDecodedByteBudget(MAX_DECODED_BYTES).build();
        requireSource(source, catalog);
        return source;
    }

    /** Recompute the original complete membership seal and validate the bounded source contract. */
    public static AcceptedSourceSnapshot requireSource(LanceMutationSource source, CatalogExecutionBinding catalog) {
        if (!source.hasAcceptedSnapshot() || !source.hasExactReceipts() || !source.hasIntent()
                || !source.getUnknownFields().asMap().isEmpty()
                || source.getMetadataBudgetBytes() <= 0 || source.getMetadataBudgetBytes() > MAX_METADATA_BYTES
                || source.getPhysicalRowBudget() <= 0 || source.getPhysicalRowBudget() > MAX_PHYSICAL_ROWS
                || source.getDecodedByteBudget() <= 0 || source.getDecodedByteBudget() > MAX_DECODED_BYTES) {
            throw new IllegalArgumentException("Mutation requires its exact bounded source and intent");
        }
        var snapshot = SourceSnapshotCodec.decode(source.getAcceptedSnapshot(), catalog);
        var receipts = source.getExactReceipts();
        if (snapshot.exactRevisionScopeSha256().isEmpty()
                || snapshot.manifestSize() > source.getMetadataBudgetBytes()
                || receipts.getPhysicalProjectionCount() != 0
                || receipts.getCompleteDataObjects() != receipts.getObjectsCount()) {
            throw new IllegalArgumentException("Mutation does not carry a complete original source");
        }
        NativeDatasetReadReceiptCodec.decodeSelection(receipts, snapshot, Optional.empty());
        requireIntent(source.getIntent());
        if (source.getIntent().getPublicationIntentId().equals(snapshot.membershipId())) {
            throw new IllegalArgumentException("Candidate identity must differ from accepted base membership");
        }
        return snapshot;
    }

    private static void requireIntent(LanceMutationIntent intent) {
        if (!intent.getUnknownFields().asMap().isEmpty()
                || !Sha256Digests.isSha256Hex(intent.getPublicationIntentId())
                || intent.getTimestampEpochNanos() <= 0
                || !UUID.fromString(intent.getTransactionUuid()).toString().equals(intent.getTransactionUuid())) {
            throw new IllegalArgumentException("Mutation needs its immutable original candidate identity");
        }
    }

    /** Validate a bounded stable-row operation before entering the SDK. */
    public static AcceptedSourceSnapshot requireRequest(PrepareRowDeleteRequest request) {
        var source = requireSource(request.getSource(), request.getCatalog());
        if (!request.getUnknownFields().asMap().isEmpty() || request.getStableRowIdsCount() == 0
                || request.getStableRowIdsCount() > request.getSource().getPhysicalRowBudget()
                || request.getStableRowIdsList().stream().distinct().count() != request.getStableRowIdsCount()
                || !request.getDatasetUri().equals(source.datasetUri()) || request.getVersion() != source.version()
                || !request.getManifestSha256().equals(request.getSource().getAcceptedSnapshot().getManifestSha256())) {
            throw new IllegalArgumentException("Row deletion requires exact bounded stable rows and source");
        }
        requireTenant(request.getSecurity(), source);
        return source;
    }

    /**
     * Bind only the immutable typed field change. This is a wire description, not SDK dispatch admission,
     * field allocation proof or permission to publish. The existing request gate remains independent.
     */
    public static PrepareSchemaEvolutionRequest.Builder bindSchemaChange(PrepareSchemaEvolutionRequest.Builder builder,
            SourceSchemaEvolutionIntent intent) {
        builder.clearChange().clearColumnNames().clearNewFieldSchema();
        if (intent.change() instanceof SourceSchemaEvolutionIntent.RenameColumn rename) {
            return builder.setOperation(SchemaEvolutionOperation.SCHEMA_EVOLUTION_OPERATION_RENAME_COLUMN)
                    .addAllColumnNames(List.of(rename.sourceName(), rename.targetName()))
                    .setRenameField(LanceRenameField.newBuilder().setFieldId(rename.fieldId())
                            .setSourceName(rename.sourceName()).setTargetName(rename.targetName()));
        }
        if (intent.change() instanceof SourceSchemaEvolutionIntent.DropColumn drop) {
            return builder.setOperation(SchemaEvolutionOperation.SCHEMA_EVOLUTION_OPERATION_DROP_COLUMN)
                    .addColumnNames(drop.sourceName()).setDropField(LanceDropField.newBuilder()
                            .setFieldId(drop.fieldId()).setSourceName(drop.sourceName()));
        }
        if (intent.change() instanceof SourceSchemaEvolutionIntent.AddNullableColumn addition) {
            byte[] declaration = addition.arrowFieldSchema();
            requireNullableField(addition.fieldId(), addition.targetName(), declaration);
            return builder.setOperation(SchemaEvolutionOperation.SCHEMA_EVOLUTION_OPERATION_ADD_NULL_COLUMN)
                    .addColumnNames(addition.targetName()).setAddNullableField(LanceAddNullableField.newBuilder()
                            .setAllocatedFieldId(addition.fieldId()).setFieldAllocationId(intent.fieldAllocationId())
                            .setArrowFieldSchema(ByteString.copyFrom(declaration)));
        }
        if (intent.change() instanceof SourceSchemaEvolutionIntent.ChangeColumnType change) {
            requireWidenedField(change);
            return builder.setOperation(SchemaEvolutionOperation.SCHEMA_EVOLUTION_OPERATION_CHANGE_COLUMN_TYPE)
                    .addColumnNames(change.sourceName())
                    .setChangeColumnType(org.pangrova.protocol.v2.LanceChangeColumnType.newBuilder()
                            .setFieldId(change.fieldId()).setSourceName(change.sourceName())
                            .setAllocatedFieldId(change.allocatedFieldId())
                            .setFieldAllocationId(intent.fieldAllocationId())
                            .setArrowFieldSchema(ByteString.copyFrom(change.arrowFieldSchema())));
        }
        throw new IllegalArgumentException("Unsupported typed schema evolution");
    }

    private static void requireWidenedField(SourceSchemaEvolutionIntent.ChangeColumnType change) {
        requireField(change.fieldId(), change.sourceName());
        var type = requireNullableField(change.allocatedFieldId(), change.sourceName(), change.arrowFieldSchema());
        if (!type.equals(new org.apache.arrow.vector.types.pojo.ArrowType.Int(64, true))) {
            throw new IllegalArgumentException("Type change requires a signed BIGINT declaration");
        }
    }

    private static org.apache.arrow.vector.types.pojo.ArrowType requireNullableField(
            int id, String name, byte[] bytes) {
        requireField(id, name);
        var framing = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        if (bytes.length < 8 || framing.getInt() != MessageSerializer.IPC_CONTINUATION_TOKEN
                || framing.getInt() != bytes.length - 8) {
            throw new IllegalArgumentException("Nullable field requires one exact Arrow IPC schema message");
        }
        try (var channel = new ReadChannel(Channels.newChannel(new ByteArrayInputStream(bytes)))) {
            var schema = MessageSerializer.deserializeSchema(channel);
            if (schema == null || channel.bytesRead() != bytes.length || schema.getFields().size() != 1
                    || !schema.getCustomMetadata().isEmpty()) {
                throw new IllegalArgumentException("Nullable field requires a single Arrow field declaration");
            }
            var field = schema.getFields().get(0);
            if (!name.equals(field.getName()) || !field.isNullable() || !field.getChildren().isEmpty()
                    || field.getDictionary() != null || !field.getMetadata().isEmpty()) {
                throw new IllegalArgumentException("Nullable field declaration differs from its ordinary typed intent");
            }
            return field.getType();
        } catch (IOException failure) {
            throw new IllegalArgumentException("Invalid nullable Arrow field declaration", failure);
        }
    }

    /** Validate the typed SDK field operation and exact accepted source before preparation. */
    public static AcceptedSourceSnapshot requireRequest(PrepareSchemaEvolutionRequest request) {
        var source = requireSource(request.getSource(), request.getCatalog());
        if (!request.getUnknownFields().asMap().isEmpty()
                || !request.getDatasetUri().equals(source.datasetUri()) || request.getVersion() != source.version()
                || !request.getManifestSha256().equals(request.getSource().getAcceptedSnapshot().getManifestSha256())) {
            throw new IllegalArgumentException("Schema evolution requires its exact accepted source");
        }
        requireTenant(request.getSecurity(), source);
        switch (request.getChangeCase()) {
            case RENAME_FIELD -> {
                var change = request.getRenameField();
                requireField(change.getFieldId(), change.getSourceName());
                requireField(change.getFieldId(), change.getTargetName());
                if (!change.getUnknownFields().asMap().isEmpty()
                        || change.getSourceName().equals(change.getTargetName())
                        || request.getOperation() != SchemaEvolutionOperation.SCHEMA_EVOLUTION_OPERATION_RENAME_COLUMN
                        || !request.getColumnNamesList().equals(List.of(change.getSourceName(), change.getTargetName()))
                        || !request.getNewFieldSchema().isEmpty()) {
                    throw new IllegalArgumentException("Expected exactly the selected field rename");
                }
            }
            case DROP_FIELD -> {
                var change = request.getDropField();
                requireField(change.getFieldId(), change.getSourceName());
                if (!change.getUnknownFields().asMap().isEmpty()
                        || request.getOperation() != SchemaEvolutionOperation.SCHEMA_EVOLUTION_OPERATION_DROP_COLUMN
                        || !request.getColumnNamesList().equals(List.of(change.getSourceName()))
                        || !request.getNewFieldSchema().isEmpty()) {
                    throw new IllegalArgumentException("Expected exactly the selected field removal");
                }
            }
            case ADD_NULLABLE_FIELD -> nullableChange(request);
            case CHANGE_COLUMN_TYPE -> typeChange(request);
            default -> throw new IllegalArgumentException("Schema evolution needs a typed field operation");
        }
        return source;
    }

    static SourceSchemaEvolutionIntent.ChangeColumnType typeChange(PrepareSchemaEvolutionRequest request) {
        var field = request.getChangeColumnType();
        if (!request.hasChangeColumnType() || !field.getUnknownFields().asMap().isEmpty()
                || request.getOperation() != SchemaEvolutionOperation.SCHEMA_EVOLUTION_OPERATION_CHANGE_COLUMN_TYPE
                || !request.getColumnNamesList().equals(List.of(field.getSourceName()))
                || !request.getNewFieldSchema().isEmpty() || !Sha256Digests.isSha256Hex(field.getFieldAllocationId())
                || field.getArrowFieldSchema().size() > 64 * 1024) {
            throw new IllegalArgumentException("Expected one original field and one bounded replacement");
        }
        var change = new SourceSchemaEvolutionIntent.ChangeColumnType(field.getFieldId(), field.getSourceName(),
                field.getArrowFieldSchema().toByteArray(), field.getAllocatedFieldId());
        requireWidenedField(change);
        return change;
    }

    static SourceSchemaEvolutionIntent.AddNullableColumn nullableChange(PrepareSchemaEvolutionRequest request) {
        var field = request.getAddNullableField();
        if (!request.hasAddNullableField() || !field.getUnknownFields().asMap().isEmpty()
                || request.getOperation() != SchemaEvolutionOperation.SCHEMA_EVOLUTION_OPERATION_ADD_NULL_COLUMN
                || request.getColumnNamesCount() != 1 || !request.getNewFieldSchema().isEmpty()
                || !Sha256Digests.isSha256Hex(field.getFieldAllocationId())
                || field.getArrowFieldSchema().size() > 64 * 1024) {
            throw new IllegalArgumentException("Expected exactly one bounded nullable field allocation");
        }
        byte[] declaration = field.getArrowFieldSchema().toByteArray();
        var change = new SourceSchemaEvolutionIntent.AddNullableColumn(
                field.getAllocatedFieldId(), request.getColumnNames(0), declaration);
        requireNullableField(change.fieldId(), change.targetName(), declaration);
        return change;
    }

    private static void requireField(int id, String name) {
        if (id < 0 || name == null || name.isBlank() || name.length() > 1024
                || org.pangrova.connector.api.metadata.table.RetainedLogicalRowIdentity.FIELD_NAME
                        .equalsIgnoreCase(name)) {
            throw new IllegalArgumentException("Schema evolution requires one exact user field");
        }
    }

    private static void requireTenant(SecurityContext security, AcceptedSourceSnapshot source) {
        if (!source.tenant().equals(security.getTenantId()) || security.getPrincipal().isBlank()) {
            throw new IllegalArgumentException("Mutation requires the accepted source tenant and principal");
        }
    }

    /** Admit only joined original SDK row-mutation candidate bytes, not a publication. */
    public static LanceMutationCandidate requireCandidate(PrepareRowDeleteRequest request,
            PrepareRowDeleteResult result) {
        requireRequest(request);
        requireCandidate(request.getSource(), result.getCandidate(), result.getNewVersion(),
                result.getSdkJoined(), result.getTransactionBytes());
        if (!result.getUnknownFields().asMap().isEmpty()
                || !result.getManifestSha256().equals(result.getCandidate().getSourceManifestSha256())) {
            throw new IllegalArgumentException("Row mutation response digest differs from original source");
        }
        return result.getCandidate();
    }

    /** Admit only joined original SDK schema-mutation candidate bytes, not a publication. */
    public static LanceMutationCandidate requireCandidate(PrepareSchemaEvolutionRequest request,
            PrepareSchemaEvolutionResult result) {
        requireRequest(request);
        requireCandidate(request.getSource(), result.getCandidate(), result.getNewVersion(),
                result.getSdkJoined(), result.getTransactionBytes());
        if (!result.getUnknownFields().asMap().isEmpty()
                || !result.getManifestSha256().equals(result.getCandidate().getSourceManifestSha256())) {
            throw new IllegalArgumentException("Schema mutation response digest differs from original source");
        }
        long bytes = result.getRewriteData().size();
        if (request.hasChangeColumnType() != (bytes > 0) || bytes > MAX_REWRITE_BYTES
                || bytes + result.getCandidate().getCandidateManifestBytes().size()
                        + result.getTransactionBytes().size() > MAX_CANDIDATE_BYTES) {
            throw new IllegalArgumentException("Schema rewrite differs from its original output budget or operation");
        }
        return result.getCandidate();
    }

    static void requireCandidate(LanceMutationSource source, LanceMutationCandidate candidate,
            long version, boolean joined, ByteString transaction) {
        if (!candidate.getUnknownFields().asMap().isEmpty() || !joined
                || transaction.isEmpty() || transaction.size() > MAX_CANDIDATE_BYTES
                || candidate.getCandidateManifestBytes().isEmpty()
                || candidate.getCandidateManifestBytes().size() + (long) transaction.size() > MAX_CANDIDATE_BYTES
                || !candidate.getIntent().equals(source.getIntent())
                || !candidate.getTransactionSha256().equals(ProtocolChecksums.sha256(transaction.toByteArray()))
                || version != Math.addExact(source.getAcceptedSnapshot().getVersion(), 1)
                || !candidate.getSourceManifestSha256().equals(source.getAcceptedSnapshot().getManifestSha256())
                || candidate.getCandidateManifestSha256().equals(candidate.getSourceManifestSha256())
                || !candidate.getCandidateManifestSha256().equals(
                        ProtocolChecksums.sha256(candidate.getCandidateManifestBytes().toByteArray()))) {
            throw new IllegalArgumentException("Mutation candidate lacks exact original joined SDK bytes");
        }
        AcceptedSourceSnapshot.requireRelativePath(candidate.getTransactionRelativePath());
    }
}
