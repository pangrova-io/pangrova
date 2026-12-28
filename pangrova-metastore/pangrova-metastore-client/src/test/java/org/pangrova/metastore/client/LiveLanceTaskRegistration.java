package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceBootstrapCodec.Row;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.SessionCommitted;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.SubjectCommitted;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.VerifiedAdmission;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FreezeQuery;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.OpenSession;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Session;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient.OriginalTaskRegistration;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient.TaskRegistered;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient.Unavailable;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.NativeWriteBinder;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan.Partition;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Original Lance V2 append over real mTLS. Historical SDK facts and object versions are test fixtures. */
final class LiveLanceTaskRegistration {
    private static final String EXECUTION = "lance-original-append";
    private static final Owner OWNER = new Owner("tenant", "writer");
    private static final String TASK = "append-task";
    private static final String URI = "s3://bucket/events";
    private static final String SQL = "INSERT INTO lake.raw.events VALUES (X'01')";
    // OriginalSourceTaskEvidence.eagerInsertReceipt for lake.raw.events with the eager INSERT
    // declaration (ab*32 schema, cd*32 generated-column digest, no models, no retained reads).
    private static final String INSERT_RECEIPT = "e716777650202736324b7297c9afd1504af94eeb617f13f48b06dbafedbc9b8c";
    private static final Duration LIMIT = Duration.ofSeconds(10);

    private LiveLanceTaskRegistration() {}

    static List<Row> history() throws IOException {
        var rows = new ArrayList<Row>();
        rows.add(SourceBootstrapCodec.aclAuthorizationRevision(1));
        rows.add(SourceBootstrapCodec.sessionTenantRoster(OWNER.tenant()));
        try (var input = LiveLanceTaskRegistration.class.getResourceAsStream("/bootstrap/lance-accepted-v2.hex")) {
            assertNotNull(input);
            var lines = new String(input.readAllBytes(), StandardCharsets.US_ASCII).lines().toList();
            assertEquals(25, lines.size());
            for (String line : lines) {
                String[] fields = line.split(" ");
                assertEquals(4, fields.length);
                rows.add(new Row(HexFormat.of().parseHex(fields[2]), HexFormat.of().parseHex(fields[3]),
                        Integer.parseInt(fields[0]), Boolean.parseBoolean(fields[1])));
            }
        }
        return List.copyOf(rows);
    }

    static void requireBaseline(VerifiedCoordinatorCatalogBaseline baseline) {
        assertEquals(1, baseline.records().size());
        var catalog = CatalogCellVerifier.verify(baseline.records().get(0));
        assertEquals("lake", catalog.name());
        assertEquals("catalog-inc", catalog.incarnation());
        assertEquals(2, catalog.descriptorRevision());
        assertEquals("lance", catalog.provider());
        assertEquals(CatalogCellVerifier.CatalogState.ACTIVE, catalog.state());
        assertEquals(List.of(OWNER.tenant()), catalog.tenants());
        assertTrue(catalog.nativeFormatOwner().isEmpty());
    }

    static void verify(Path work, MetaRoute source, MetaRoute execution, MetaClient coordinator,
            CoordinatorMembershipSession membership, MetaClient authentication, MetaClient worker,
            WorkerLease lease) throws IOException {
        var end = Instant.now().plus(LIMIT).truncatedTo(ChronoUnit.MILLIS);
        var workflow = MetaCallDeadline.start(end, LIMIT);
        var owners = coordinator.executionOwner(execution, membership.expectedPrivatePeerFence(), 8);
        var acquire = LiveQueryJournal.tenantRequest(EXECUTION).toBuilder();
        acquire.getAcquireFreshBuilder().getTenantPermitBuilder().setTenantId(OWNER.tenant());
        var reply = owners.begin(acquire.build(), end).submit();
        assertTrue(reply.hasReceipt(), reply::toString);
        var owner = reply.getReceipt().getAnchor().getAnchor();
        var id = lease.getFence().getIdentity();
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(EXECUTION).setTaskId(TASK)
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(execution.authorityEpoch())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.getOwnerId())
                        .setOwnerIncarnation(owner.getOwnerIncarnation()).setFencingToken(owner.getFencingToken()))
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId(id.getAdmissionDomainId())
                        .setIncarnationId(id.getIncarnationId())).build();
        var issuer = authentication.sourceIssuerAuthority(source);
        var authenticated = Instant.now();
        var identity = issuer.requireIssuerActor(OWNER, issuer.currentIssuerActor(end, workflow), workflow);
        var opened = issuer.mutateSession(identity,
                new OpenSession(UUID.randomUUID(), hash("lance-open"), List.of(), 300_000L), end, workflow);
        var session = assertInstanceOf(SessionCommitted.class, opened, opened::toString);
        var query = new FreezeQuery(identity, EXECUTION, new Session(session.session(), session.revision()),
                hash(SQL), session.properties());
        var frozen = issuer.freeze(query, end, workflow);
        var selected = assertInstanceOf(VerifiedAdmission.class, frozen, frozen::toString);
        var reread = issuer.readAdmission(query, end, end, workflow);
        assertEquals(selected.admission(), assertInstanceOf(VerifiedAdmission.class, reread).admission());
        var subject = issuer.issueSubject(identity, selected, authenticated, end, hash(SQL), end, workflow);
        var committed = assertInstanceOf(SubjectCommitted.class, subject, subject::toString);
        assertEquals(SourceIssuerIntentCodec.subjectCommitment(identity, selected.admission(), authenticated,
                end, hash(SQL)), committed.attestationSha256());

        var original = registration(work, attempt, id.getWorkerId(), end);
        var denied = worker.sourcePublicationAuthority(source).registerOriginalTask(original, workflow);
        assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                assertInstanceOf(Unavailable.class, denied, denied::toString).reason());
        var client = coordinator.sourcePublicationAuthority(source);
        var foreign = new OriginalTaskRegistration(EXECUTION, TASK, "worker-beta", original.taskRequest(),
                original.admissionSeal(), original.originalWriteBinding(), original.authorizationReceiptSha256(),
                original.writeBindingFrame(), original.requestFrame(), original.partitions(), end);
        var mismatched = client.registerOriginalTask(foreign, workflow);
        assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                assertInstanceOf(Unavailable.class, mismatched, mismatched::toString).reason());
        var accepted = client.registerOriginalTask(original, workflow);
        var receipt = assertInstanceOf(TaskRegistered.class, accepted, accepted::toString).receipt();
        assertEquals(5, receipt.getTaskProgress().getAction());
        assertEquals(32, receipt.getTaskProgress().getStateSha256().size());
        var replay = client.registerOriginalTask(original, workflow);
        assertEquals(receipt, assertInstanceOf(TaskRegistered.class, replay, replay::toString).receipt());
    }

    private static OriginalTaskRegistration registration(Path work, TaskAttemptId attempt,
            String worker, Instant end) throws IOException {
        var schema = digest("0c");
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("catalog-inc").setCatalogRevision(2)
                .setConfigurationFingerprint(digest("2c")).build();
        var logical = ByteString.copyFromUtf8("bounded-original-arrow-schema-fixture");
        var allocation = OriginalArrowInputAllocation.newBuilder().setWriteId("write-id")
                .setGeneration("generation").setDatasetSchemaFenceSha256(schema)
                .addWriteColumnNames("blob").setLogicalSchemaIpc(logical)
                .setLogicalSchemaSha256(ProtocolChecksums.sha256(logical)).setMaximumRows(2)
                .setMaximumObjectBytes(4096).setMaximumTotalBytes(8192).setMaximumObjects(2).build();
        var payload = ByteString.copyFromUtf8("exact original output fixture");
        String membership = "08".repeat(32);
        var snapshot = AcceptedSourceSnapshotRef.newBuilder().setCatalog(catalog)
                .setTableId("source-one").setTableGeneration(1).setAcceptedOriginCatalogRevision(2)
                .setMembershipId(membership).setNamingScheme("V2").setSizeBytes(80)
                .setManifestRelativePath("_pangrova/prepared/" + membership + ".manifest")
                .setManifestSha256(digest("15")).setDatasetUri(URI).setVersion(2).setTenantId(OWNER.tenant())
                .setPhysicalSchemaSha256(schema).setClosureProfileValue(2)
                .setExactRevisionScopeSha256(digest("07").getDigest()).build();
        var original = LanceWriteBinding.newBuilder().setDatasetUri(URI)
                .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                .setExpectedReadVersion(2).setSchemaFenceSha256(schema).setWriteId("write-id")
                .setGeneration("generation").setCatalog(catalog).setAllocationStagingPrefix("_pangrova/staging")
                .setTransactionStagingPrefix("_pangrova/staging").addWriteColumnNames("blob")
                .setBaseSnapshot(snapshot).setOriginalInputAllocation(allocation)
                .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setPayload(payload)
                        .setPayloadChecksum(ProtocolChecksums.sha256(payload)).addWriteColumnNames("blob")).build();
        var binding = WriteOutputBinding.newBuilder().setLance(original).build();
        var plan = ByteString.copyFrom(new byte[]{1});
        var initial = TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setSubstraitPlan(plan).setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan))
                .setDeadlineEpochMs(end.toEpochMilli()).setTaskKind(TaskKind.TASK_KIND_WRITE)
                .setSecurity(SecurityContext.newBuilder().setTenantId(OWNER.tenant()).setPrincipal(OWNER.principal()))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setNativeMemoryBytes(1_048_576).setSpillBytes(8192).setObjectStoreWriteBytes(8192))
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(
                        WriteTaskOptions.newBuilder().setTargetTable("lake.raw.events")
                                .setWriteMode("INSERT").setOutputBinding(binding))).build();
        String root = URI + "/" + NativeWriteBinder.attemptPrefix(original.getAllocationStagingPrefix(), attempt)
                + "/original-arrow";
        var storage = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(root)
                .setRequireS3Version(true).setExactRevisionScopeSha256(snapshot.getExactRevisionScopeSha256()).build();
        var task = OriginalArrowInputTaskPlan.bind(initial, allocation, storage);
        var seal = CanonicalTaskAdmissionSeals.create(task);
        return new OriginalTaskRegistration(EXECUTION, TASK, worker, task.toByteArray(), seal.toByteArray(),
                binding.toByteArray(), HexFormat.of().parseHex(INSERT_RECEIPT), frame(work, binding.toByteArray(), 1),
                frame(work, task.toByteArray(), 2), List.of(new Partition(0, 0)), end);
    }

    private static ObjectRef frame(Path work, byte[] raw, int role) throws IOException {
        String digest = Sha256Digests.sha256Hex(raw);
        String key = "private/source-frame/" + hash(EXECUTION) + "/" + role + "/"
                + (role == 1 ? "logical" : hash(TASK)) + "/" + digest + ".pb";
        var file = work.resolve(key);
        Files.createDirectories(file.getParent());
        Files.write(file, raw, StandardOpenOption.CREATE_NEW);
        assertArrayEquals(raw, Files.readAllBytes(file));
        return new ObjectRef(new ExactObjectRevision(StorageType.S3, "0b".repeat(32), key,
                UUID.randomUUID().toString(), raw.length), digest);
    }

    private static Checksum digest(String octet) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.fromHex(octet.repeat(32))).build();
    }

    private static String hash(String value) {
        return Sha256Digests.sha256Hex(value.getBytes(StandardCharsets.UTF_8));
    }
}
