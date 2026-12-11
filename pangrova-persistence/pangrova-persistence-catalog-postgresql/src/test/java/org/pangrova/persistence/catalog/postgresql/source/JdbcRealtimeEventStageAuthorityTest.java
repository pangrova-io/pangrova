package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.data.RealtimeCdcEventStage;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcTaskIssuanceTransaction;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.RealtimeEventTaskContract;
import org.pangrova.protocol.catalog.RealtimeEventAcknowledgement;
import org.pangrova.protocol.catalog.RealtimeEventStageAuthority;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.rest.task.RealtimeEventCustodyWire;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.CdcIngestBinding;
import org.pangrova.protocol.v2.CdcSourceRange;
import org.pangrova.protocol.v2.CdcWriteOperation;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Original staged object transfer using real local S3 SDK and PostgreSQL; not Native MemWAL acceptance. */
@Isolated
class JdbcRealtimeEventStageAuthorityTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("scope", "instance", 1);
    private static final String REGISTRY_ONLY_INVENTORY =
            "CjIIAhogRdVbleB2e7KyN0ENsyhXMAxZ2xaezSU0lUC4Od3Gd8giDGFpLW5hdGl2ZS1y"
                    + "MigBMhZtZXRhZGF0YS1yZWdpc3RyeS10ZXN0";
    @TempDir Path directory;

    @Test void originalEventFragmentsKeepExactVersionsAndReplayWithoutSecondPut() throws Exception {
        verify(MigratedPostgres.create(), directory);
    }

    static void verify(DataSource db, Path directory) throws Exception {
        try (var fixture = new S3VersionedMultipartFixture(directory, "bucket", "");
                var trusted = fixture.trustInIsolatedJvm();
                var stores = new S3ObjectStoreAccessorProvider(
                        StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture")))) {
            var base = seed(db, fixture.endpoint());
            var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3, ROOT,
                    fixture.endpoint(), "us-east-1", Map.of(), Map.of("path-style-access", "true"));
            assertThat(base.exactRevisionScopeSha256()).isEqualTo(location.revisionScopeSha256());
            var request = issue(db, base);
            var peer = WorkerExecutionIdentity.from(request.getAttempt().getWorkerExecutionIdentity());
            var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), ROOT);
            var authority = new JdbcRealtimeEventStageAuthority(db);
            var accessor = stores.accessor(location.profile());
            var source = new CdcSourceIncarnation("fixture", "actual-source-incarnation");
            var payloads = List.of("original staged batch one".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    "original staged batch two".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            var shard = UUID.fromString("00112233-4455-8677-8899-aabbccddeeff");
            var revisions = new java.util.ArrayList<ExactObjectRevision>();
            for (int ordinal = 0; ordinal < payloads.size(); ordinal++) {
                byte[] payload = payloads.get(ordinal);
                long offset = 10 + ordinal * 3;
                var fragment = new RealtimeCdcEventStage.Batch(source, "orders", 0, shard,
                        offset, offset + 1, 1, payload);
                var template = RealtimeEventStageReceipts.template(request, fragment);
                var path = template.getRelativePath();
                var target = ReservedObjectTransfer.preflight(accessor, location, path, payload.length, fragment.sha256());
                try (var session = authority.open(RealtimeEventTaskContract.issued(request, peer, scope))) {
                    var slot = session.reserve(RealtimeEventStageReceipts.fragment(template), target.target());
                    assertThat(slot.state()).isEqualTo(CatalogWriteObjectState.RESERVED);
                    var verified = ReservedObjectTransfer.submit(accessor, location, path,
                            new Original(session, slot.slot(), authority, request, peer),
                            new ByteArrayInputStream(payload), "application/octet-stream");
                    revisions.add(verified.revision());
                    var receipt = RealtimeEventStageReceipts.completed(request, template, verified.revision());
                    assertThat(ObjectRevisionCodec.decode(receipt.getOriginalRevision())).isEqualTo(verified.revision());
                }
                try (var reopened = authority.open(RealtimeEventTaskContract.issued(request, peer, scope))) {
                    var slot = reopened.reserve(RealtimeEventStageReceipts.fragment(template), target.target());
                    assertThat(slot.state()).isEqualTo(CatalogWriteObjectState.VERIFIED);
                    assertThat(ReservedObjectTransfer.recoverAcknowledged(accessor, location, path,
                            new Original(reopened, slot.slot(), authority, request, peer)).revision()).isEqualTo(revisions.get(ordinal));
                }
            }
            try (var c = db.getConnection(); var s = c.createStatement(); var rows = s.executeQuery("""
                    SELECT count(*),sum(bytes),count(DISTINCT object_version) FROM write_commit_reserved_objects
                    WHERE realtime_event_slot IS NOT NULL AND state='VERIFIED'
                    """)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(2);
                assertThat(rows.getLong(2)).isEqualTo(payloads.stream().mapToInt(p -> p.length).sum());
                assertThat(rows.getLong(3)).isEqualTo(2);
            }
            try (var c = db.getConnection(); var s = c.createStatement(); var rows = s.executeQuery("""
                    SELECT (SELECT count(*) FROM write_commit_journal),
                           (SELECT count(*) FROM iceberg_object_owners WHERE worker_realtime_event)
                    """)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isZero();
                assertThat(rows.getLong(2)).isEqualTo(1);
            }
        }
    }

    private static AcceptedSourceSnapshot seed(DataSource db, String endpoint) throws Exception {
        try (var c = db.getConnection(); var s = c.createStatement()) {
            c.setAutoCommit(false);
            s.execute("""
                    INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                    VALUES('scope','CONNECTOR','lance','ACTIVE',
                    '{"warehouse":"s3://bucket/warehouse","native.storage.s3.endpoint":"%s",
                      "native.storage.s3.region":"us-east-1","native.storage.s3.path-style-access":"true",
                      "native.storage.s3.tls-enabled":"true"}','instance',1)
                    """.formatted(endpoint));
            s.execute("INSERT INTO managed_source_schemas VALUES ('scope','instance','tenant','db')");
            s.execute("""
                    INSERT INTO managed_source_heads VALUES('scope','instance','tenant','db','records','table-id',
                    's3://bucket/warehouse/table.lance',1,3,2,4,decode(repeat('ab',32),'hex'),decode('01','hex'))
                    """);
            s.execute("""
                    INSERT INTO tenants(tenant_id,name,status,created_at,updated_at)
                    VALUES('tenant','fixture tenant','ACTIVE',clock_timestamp(),clock_timestamp())
                    """);
            s.execute("INSERT INTO tenant_user_memberships VALUES ('writer','tenant','MEMBER')");
            var base = JdbcSourceExactClosuresIntegrationTest.createOrdinaryAcceptedAppend(c,
                    JdbcSourceNamespace.exactRevisionScope(c, DEPLOYMENT, ROOT));
            UUID controlTable = UUID.randomUUID();
            try (var registry = c.prepareStatement("""
                    INSERT INTO table_control_registry(table_id,catalog_name,schema_name,table_name,format,
                        format_table_uuid,format_location,ownership_mode,state,provenance,catalog_incarnation_id,
                        catalog_revision,metadata_revision,version_token,owner_principal)
                    VALUES(?,'scope','db','records','LANCE','table-id',?,'MANAGED','ACTIVE','CREATED',
                        'instance',1,1,'fixture-accepted','writer')
                    """); var name = c.prepareStatement("""
                    INSERT INTO table_control_name_reservation(catalog_name,schema_name,table_name,table_id)
                    VALUES('scope','db','records',?)
                    """)) {
                registry.setObject(1, controlTable); registry.setString(2, ROOT); registry.executeUpdate();
                name.setObject(1, controlTable); name.executeUpdate();
            }
            s.execute("""
                    INSERT INTO ingestion_stream_state(stream_name,tenant_id,lifecycle_state,target_table,
                        source_properties,source_format,stream_properties,creator_identity,coordinator_id,epoch,
                        created_at,updated_at,checkpoint_id,source_provider)
                    VALUES('events','tenant','RUNNING','scope.db.records','{}','fixture',
                        '{"cdc.target.kind":"EVENT_TABLE"}','writer','coordinator',1,
                        clock_timestamp(),clock_timestamp(),'event-checkpoint','fixture')
                    """);
            s.execute("UPDATE ingestion_stream_state SET source_incarnation='actual-source-incarnation'");
            s.execute("""
                    INSERT INTO ingestion_stream_offsets(stream_name,topic,partition_id,committed_offset,
                        updated_at,initial_position)
                    VALUES('events','orders',0,10,clock_timestamp(),
                        '{"checkpointId":"event-checkpoint","provider":"fixture","origin":"EARLIEST",
                          "beginOffset":10,"endOffset":20,"nextOffset":10}'::jsonb)
                    """);
            c.commit();
            return base;
        }
    }

    private static TaskRequest issue(DataSource db, AcceptedSourceSnapshot base) throws Exception {
        var owner = new JdbcExecutionAnchorStore(db)
                .tryAcquire("cdc-events-1", "coordinator", "process", Duration.ofMinutes(5)).orElseThrow();
        var peer = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        String worker = UUID.randomUUID().toString();
        try (var c = db.getConnection(); var register = c.prepareStatement("""
                INSERT INTO worker_registry(worker_id,host,http_port,transport_port,last_heartbeat_ms,
                    registered_at_ms,admission_domain_id,incarnation_id,capability_inventory_proto)
                VALUES (?,'worker',8081,8082,?,?,?,?,?)
                """)) {
            register.setString(1, worker); register.setLong(2, System.currentTimeMillis());
            register.setLong(3, System.currentTimeMillis()); register.setString(4, peer.admissionDomainId());
            register.setString(5, peer.incarnationId()); register.setString(6, REGISTRY_ONLY_INVENTORY);
            register.executeUpdate();
        }
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("scope").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var allocation = new RealtimeCdcEventAllocation(base, "fixture-observed-memwal", UUID.randomUUID());
        var handle = SerializedConnectorOutputHandle.newBuilder().setTypeUrl("fixture-event-handle").setCodecVersion(1)
                .setPayload(ByteString.copyFromUtf8("fixture allocated event table"))
                .setPayloadChecksum(ProtocolChecksums.sha256(ByteString.copyFromUtf8("fixture allocated event table")))
                .addAllWriteColumnNames(RealtimeCdcEventSchema.names());
        var output = WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder()
                .setCatalog(catalog).setOutputHandle(handle));
        var binding = CdcIngestBinding.newBuilder().setStreamId("events").setTenantId("tenant")
                .setSourceOwnershipEpoch("1").setSourceProvider("fixture")
                .setSourceIncarnation("actual-source-incarnation").setFormatId("fixture")
                .setWrite(output).setCommitIntentId("fixture-event-intent")
                .setCommitIdentitySha256(ProtocolChecksums.sha256(new byte[]{2})).setTargetTableUuid(base.tableId())
                .setBaseSnapshotId(base.version()).addAllowedOperations(CdcWriteOperation.CDC_WRITE_OPERATION_INSERT)
                .setRealtimeOutput(RealtimeEventTaskContract.encode(allocation, catalog, "scope.db.records",
                        "event-checkpoint", new byte[]{3}))
                .addRanges(CdcSourceRange.newBuilder().setTopic("orders").setPartition(0).setStartOffset(10).setEndOffset(11))
                .addRanges(CdcSourceRange.newBuilder().setTopic("orders").setPartition(0).setStartOffset(13).setEndOffset(14));
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId()).setTaskId("real-event-task")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(owner.fencingToken()).setWorkerExecutionIdentity(peer.toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()));
        var request = TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).setAttempt(attempt)
                .setTaskKind(TaskKind.TASK_KIND_CDC_INGEST).setCdcIngest(binding)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("writer"))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("event-grant").setCpuSlots(1)
                        .setJvmHeapBytes(64L*1024*1024).setNativeMemoryBytes(64L*1024*1024)
                        .setObjectStoreReadBytes(128).setObjectStoreWriteBytes(128))
                .setDeadlineEpochMs(owner.expiresAt().minusSeconds(1).toEpochMilli()).build();
        var seal = CanonicalTaskAdmissionSeals.create(request);
        var event = new TaskStateEvent(new JournalEventContext(UUID.randomUUID(), System.currentTimeMillis(), owner.ownerId()),
                owner.executionId(), request.getAttempt().getTaskId(), worker, "SCHEDULED", 0, 0,
                new TaskIssuance("worker", 8081, owner.ownerIncarnation(), owner.fencingToken(), seal.toByteArray(),
                        RealtimeEventTaskContract.inventory(request), null,
                        new TaskIssuance.DrainIdentity(Sha256Digests.sha256Hex(seal.getAttempt().toByteArray()), false)));
        try (var c = db.getConnection()) {
            c.setAutoCommit(false); JdbcTaskIssuanceTransaction.append(c, event); c.commit();
        }
        return request;
    }

    private record Original(RealtimeEventStageAuthority.Session session, RealtimeEventStageAuthority.Slot slot,
            JdbcRealtimeEventStageAuthority authority, TaskRequest request, WorkerExecutionIdentity peer)
            implements ReservedObjectTransfer.OriginalReservation {
        @Override public ReservedObjectTransfer.Intent intent() {
            return new ReservedObjectTransfer.Intent(slot.target(), slot.original().contentSha256());
        }
        @Override public void requireCurrent() { session.requireCurrent(); }
        @Override public void start() { session.start(slot); }
        @Override public void acknowledge(ExactObjectRevision original) {
            var wire = new RealtimeEventCustodyWire(request, slot.original(), slot.target());
            var acknowledgement = RealtimeEventAcknowledgement.from(peer, wire.acknowledge(slot, original));
            assertThat(authority.retainAcknowledgement(acknowledgement)).isEqualTo(original);
        }
        @Override public ExactObjectRevision acknowledged() { return session.acknowledged(slot); }
        @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision original, String observedSha256) {
            var verified = session.confirm(slot, original, observedSha256);
            return new ReservedObjectTransfer.Verified(verified.revision(), verified.sha256());
        }
    }
}
