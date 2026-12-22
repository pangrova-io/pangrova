package org.pangrova.coordinator.query.execution.dispatch.dag;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.execution.stage.QueryExecutionScope;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.protocol.rest.config.WriteConfig;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.LanceDatasetSchemaProfile;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class OssStableMutationTargetTest {
    private static final String TARGET = "lake.db.docs";
    private static final String EXECUTION = "mutation-owner";
    private static final String TENANT = "tenant-a";

    @Test
    void onlyTheSameLiveMutationMayPlanTheUnissuedOssParent() {
        var session = session(TENANT);
        for (var mode : List.of("UPDATE", "MERGE")) {
            var binding = binding(mode);
            var read = target(binding);
            var authorized = scope(session, mode, binding);
            NativePartitionReadPlanner.requireOssMutationOwner(EXECUTION, false, authorized, read);
            reject(EXECUTION, true, authorized, read);
            reject("another-execution", false, authorized, read);
            reject(EXECUTION, false, QueryExecutionScope.readOnly(session), read);
            reject(EXECUTION, false, scope(session("tenant-b"), mode, binding), read);
            reject(EXECUTION, false, scope(session, "UPDATE".equals(mode) ? "MERGE" : "UPDATE", binding), read);
            reject(EXECUTION, false, scope(session, "OVERWRITE", binding), read);
            reject(EXECUTION, false, authorized, read.toBuilder().setSourceId("lake.other.docs").build());
            var unrelated = read.toBuilder();
            unrelated.getCatalogBuilder().setCatalogIncarnationId("replacement");
            reject(EXECUTION, false, authorized, unrelated.build());
            var stale = read.toBuilder();
            stale.getFileDetailBuilder().getScanPartitionBuilder().getAcceptedSnapshotBuilder().setVersion(2);
            reject(EXECUTION, false, authorized, stale.build());
            var forged = read.toBuilder();
            forged.getFileDetailBuilder().getScanPartitionBuilder().getExactReadReceiptsBuilder()
                    .addPhysicalProjection("$pangrova$stable_row_id");
            reject(EXECUTION, false, authorized, forged.build());
            var substituted = binding.toBuilder();
            substituted.getOrdinaryFileBuilder().getBaseManifestBuilder().clearRevision();
            reject(EXECUTION, false, scope(session, mode, substituted.build()), read);
        }
    }

    private static void reject(String execution, boolean terminal, QueryExecutionScope scope, DataSplit split) {
        assertThatIllegalArgumentException().isThrownBy(() ->
                NativePartitionReadPlanner.requireOssMutationOwner(execution, terminal, scope, split));
    }

    private static DataSplit target(LanceWriteBinding binding) {
        var split = DataSplit.newBuilder().setConnectorId("lance").setCatalog(binding.getCatalog())
                .setSourceId(TARGET).setSourceSnapshot("3").setOpaqueLocation(binding.getDatasetUri())
                .setDataObjectId("table:3:0");
        split.getFileDetailBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE).getScanPartitionBuilder()
                .setPartitionId(0).setPhysicalRows(4).setAcceptedSnapshot(binding.getBaseSnapshot());
        return split.build();
    }

    private static LanceWriteBinding binding(String mode) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogIncarnationId("catalog-a").setCatalogRevision(2).setConnectorProvider("lance")
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        String membership = "f".repeat(64);
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "catalog-a", 2), TENANT,
                "table", 1, "oss://lake-store/warehouse/table", 3, "_pangrova/prepared/" + membership + ".manifest",
                new byte[32], new byte[32], 4, "V2", membership, 2, "7".repeat(64));
        var parent = SourceSnapshotCodec.encode(source, catalog);
        var binding = LanceWriteBinding.newBuilder().setCatalog(catalog).setDatasetUri(source.datasetUri())
                .setOperation(LanceWriteOperation.valueOf("LANCE_WRITE_OPERATION_" + mode))
                .setSchemaProfile(LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_STANDARD)
                .setSchemaFenceSha256(parent.getPhysicalSchemaSha256())
                .setExpectedReadVersion(source.version()).setBaseSnapshot(parent);
        var revision = new ExactObjectRevision(StorageType.OSS, source.exactRevisionScopeSha256(),
                "warehouse/table/" + source.manifestRelativePath(), "exact-original-version", source.manifestSize());
        binding.getOrdinaryFileBuilder().getBaseManifestBuilder().setRelativePath(source.manifestRelativePath())
                .setContentSha256(parent.getManifestSha256()).setRevision(ObjectRevisionCodec.encode(revision));
        return binding.build();
    }

    private static QueryExecutionScope scope(QuerySession session, String mode, LanceWriteBinding binding) {
        var output = WriteOutputBinding.newBuilder().setLance(binding).build();
        var write = new WriteConfig(TARGET, mode, List.of(), "LANCE", 0,
                Base64.getEncoder().encodeToString(output.toByteArray()));
        return new QueryExecutionScope(new StageExecutionContext.Live(session), Map.of(), null, List.of(),
                write, List.of(), Optional.empty(), Optional.empty());
    }

    private static QuerySession session(String tenant) {
        var owner = new ConnectorQueryAuthority() {
            @Override public String queryId() { return EXECUTION; }
            @Override public boolean isClosed() { return false; }
            @Override public void requireDrained() {}
            @Override public ConnectorQueryOperation enterOperation() { return () -> {}; }
        };
        return new QuerySession(EXECUTION, Map.of(), new UserIdentity("writer", Set.of(), Map.of(), Instant.now()),
                tenant, Optional.of(owner), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }
}
