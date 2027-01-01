package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.protocol.catalog.NativeRealtimeGenesisCodec;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintResult;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceDatasetSchemaProfile;
import org.pangrova.protocol.v2.LanceEventGenesisRequest;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.scheduler.api.enums.HealthState;

import java.util.HexFormat;
import java.util.List;

/** Prepare an empty SDK snapshot on one qualified Worker. Only MetaServer may issue object creation. */
public final class WorkerRealtimeGenesis {
    private WorkerRealtimeGenesis() {}

    public record Candidate(ByteString manifest, ByteString transaction, String transactionRelativePath,
            ByteString requestSha256, ByteString responseSha256) {}

    public static Candidate prepare(CatalogDescriptor catalog, SourceTableState declaration,
            List<ConnectorTableMetadata.Column> columns, SecurityContext security, ExecutionAnchor anchor,
            long controlEpoch, WorkerInfo worker, String intentSha256, long timestampMillis, long deadlineEpochMs,
            NativeDatasetControlClient client, java.util.function.Function<RuntimeCommand, AutoCloseable> register) {
        long deadline = Math.min(deadlineEpochMs, anchor.expiresAt().toEpochMilli());
        if (!security.getTenantId().equals(declaration.key().tenant())
                || declaration.version() != 0 || declaration.rows() != 0 || worker.healthState() != HealthState.ACTIVE
                || worker.workerExecutionIdentity() == null || deadline <= System.currentTimeMillis()) {
            throw new SecurityException("Event CREATE requires its live owner, original declaration and selected Worker");
        }
        var intent = ByteString.copyFrom(HexFormat.of().parseHex(intentSha256));
        var uuid = NativeRealtimeGenesisCodec.transactionUuid(intent);
        var schema = NativeDatasetSchemaCompiler.compile(columns);
        var input = LanceEventGenesisRequest.newBuilder().setIntentSha256(intent).setTransactionUuid(uuid)
                .setTimestampMillis(timestampMillis).setMetadataBudgetBytes(NativeRealtimeGenesisCodec.MAX_METADATA_BYTES)
                .setSchemaSha256(ByteString.copyFrom(declaration.schemaSha256())).setExecutionId(anchor.executionId())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                        .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken()))
                .setControlEpoch(controlEpoch).setTargetWorkerId(worker.workerId())
                .setTargetWorker(worker.workerExecutionIdentity().toProto());
        var request = DatasetSchemaFingerprintRequest.newBuilder().setCatalog(CatalogExecutionBindingFactory.from(catalog))
                .setSecurity(security).setSchema(schema.schema()).addAllColumnTypes(schema.columnTypes())
                .setSchemaProfile(LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_REALTIME_EVENT)
                .setDeadlineEpochMs(deadline).setEventGenesis(input).build();
        NativeRealtimeGenesisCodec.requireRequest(request);
        var command = WorkerNativeDatasetControl.command(
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCHEMA_FINGERPRINT, request);
        try (var dispatch = java.util.Objects.requireNonNull(register.apply(command))) {
            var response = client.call(WorkerNativeDatasetControl.workerEndpoint(worker), command, deadline);
            var result = response.getPayload().unpack(DatasetSchemaFingerprintResult.class);
            var candidate = NativeRealtimeGenesisCodec.requireCandidate(request, result);
            if (System.currentTimeMillis() >= deadline) {
                throw new IllegalStateException("Event genesis returned after the original owner deadline");
            }
            return new Candidate(candidate.getManifestBytes(), candidate.getTransactionBytes(),
                    "_transactions/0-" + uuid + ".txn", ProtocolChecksums.sha256(command.getPayload().getValue()).getDigest(),
                    ProtocolChecksums.sha256(response.getPayload().getValue()).getDigest());
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed event genesis result", malformed);
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot retire the original event CREATE dispatch", failure);
        }
    }
}
