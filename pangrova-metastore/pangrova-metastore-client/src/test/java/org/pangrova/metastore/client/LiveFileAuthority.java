package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.PrivilegeAuthorityClient.Operation;
import org.pangrova.metastore.client.SourceBootstrapCodec.Row;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionReplaceExpired;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.pangrova.metastore.client.SourceBootstrapWire.envelope;
import static org.pangrova.metastore.client.SourceBootstrapWire.frame;
import static org.pangrova.metastore.client.SourceBootstrapWire.utf8;
import static org.pangrova.metastore.client.SourceBootstrapWire.writeU16;
import static org.pangrova.metastore.client.SourceBootstrapWire.writeU32;
import static org.pangrova.metastore.client.SourceBootstrapWire.writeU64;

/** Signed FILE roster and an independent privilege writer for COPY admission and Worker grants. */
public final class LiveFileAuthority implements LiveQueryHostScenario.CatalogSeed {
    private final Owner administrator;
    private final boolean fileSql;
    private final boolean stage;
    private final boolean lance;
    private static final Duration LIMIT = Duration.ofSeconds(10);
    private static final String PREFIX = "fixture/query-journal";
    private static final String READER = "reader";
    private static final String PROFILE = "STORAGE_PROFILE";
    private final DataOutputStream replies;
    private final boolean spaces;
    private final boolean metadata;
    private final boolean datasetStage;
    private Optional<LiveDatasetSource> export = Optional.empty();
    private Optional<LiveDatasetSource> exportTags = Optional.empty();
    private final String journalScope;
    private final boolean ann;
    private CoordinatorMembershipSession member;
    private MetaRoute source;
    private MetaRoute execution;
    private MetaClient writer;
    private MetaClient issuer;
    private java.util.function.BooleanSupplier reportStageCapacity;

    private LiveFileAuthority(DataOutputStream replies, String scenario) {
        fileSql = "file-sql".equals(scenario);
        lance = "lance-namespace".equals(scenario);
        stage = "stage".equals(scenario) || scenario.startsWith("exact-stage:") || lance;
        administrator = new Owner(fileSql ? "e2e-tenant" : stage ? "tenant" : "tenant-a", "lake-owner");
        ann = "ann".equals(scenario);
        datasetStage = scenario.startsWith("dataset-stage:");
        journalScope = datasetStage ? scenario.substring("dataset-stage:".length()) : "29".repeat(32);
        metadata = "metadata".equals(scenario) || "dataset-export".equals(scenario) || datasetStage;
        spaces = "spaces".equals(scenario) || metadata;
        this.replies = replies;
    }

    public static void main(String[] args) throws Exception {
        var fixture = new LiveFileAuthority(new DataOutputStream(System.out), args[1]);
        System.setOut(System.err);
        if ("dataset-export".equals(args[1])) {
            fixture.export = Optional.of(LiveDatasetSource.read(Path.of(args[0])));
            var tags=Path.of(args[0]).resolve("dataset.tags");
            if (java.nio.file.Files.isRegularFile(tags)) {
                var second=LiveDatasetSource.readFile(tags);
                if (second.uuid().equals(fixture.export.orElseThrow().uuid()) || second.root().equals(fixture.export.orElseThrow().root()))
                    throw new IOException("Mixed Dataset source receipts must be independently produced");
                fixture.exportTags=Optional.of(second);
            }
        }
        var stageWorker = args[1].startsWith("exact-stage:") ? args[1].split(":") : null;
        var host = new LiveQueryHostScenario.Lifecycle<Void>(stageWorker == null ? "worker-alpha" : stageWorker[1],
                (coordinator, worker) -> {
                    if (stageWorker != null) fixture.serveExact(coordinator, worker, stageWorker);
                    else if ("dataset-export".equals(args[1])) {
                        var work = Path.of(args[0]).toRealPath();
                        // Only the temporary identities allocated by this isolated interop process.
                        for (Path material : List.of(worker.worker().rootCa(), worker.worker().certificateChain(),
                                worker.worker().privateKey(), coordinator.coordinator().certificateChain(),
                                coordinator.coordinator().privateKey())) {
                            var exact = material.toRealPath();
                            if (!exact.startsWith(work)) throw new IOException("Foreign Dataset TLS identity");
                            fixture.replies.writeUTF(work.relativize(exact).toString());
                        }
                        fixture.serveDataset(coordinator, worker);
                    }
                    else fixture.serve(coordinator);
                });
        var scenario = new LiveQueryHostScenario<>("0b".repeat(32), "0c".repeat(32), fixture.journalScope,
                PREFIX, false, false, false, Optional.of(fixture), host);
        RustMetaServerWorkerRegistryWatchInteropTest.qualify(Path.of(args[0]), Optional.of(scenario));
    }

    private static Row acl(ByteArrayOutputStream id, ByteArrayOutputStream data) {
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {30, 1});
        frame(key, SourceBootstrapCodec.SOURCE_SCOPE.toByteArray());
        frame(key, id.toByteArray());
        return new Row(key.toByteArray(), envelope(39, 1, 256L, data.toByteArray()), 1, false);
    }

    private static ByteArrayOutputStream identity(int tag, String key) {
        var out = new ByteArrayOutputStream();
        out.write(tag);
        frame(out, utf8(key));
        return out;
    }

    @Override
    public List<Row> initialRows() throws IOException {
        var rows = new ArrayList<Row>();
        if (stage) {
            rows.addAll(LiveLanceTaskRegistration.history());
            if (lance) {
                addRole(rows, administrator.principal(), "schema-owner",
                        List.of(new Grant(21, "OWNER", "CATALOG", List.of("lake"))));
                addRole(rows, "observer", "non-owner", List.of());
                return List.copyOf(rows);
            }
            addRole(rows, administrator.principal(), "file-owner", List.of(
                    new Grant(11, "OWNER", PROFILE, List.of("*")),
                    new Grant(12, "OWNER", "SCHEMA", List.of("lake", "raw"))));
            addRole(rows, "alice", READER, List.of(
                    new Grant(13, "USAGE_STAGE", "STAGE", List.of("lake", "raw", "*")),
                    new Grant(14, "READ_STAGE", "SCHEMA", List.of("lake", "raw")),
                    new Grant(15, "READ_STORAGE_PROFILE", PROFILE, List.of("*")),
                    new Grant(16, "INSERT", "SCHEMA", List.of("lake", "raw"))));
            addRole(rows, "bob", "second-reader", List.of());
            return List.copyOf(rows);
        }
        exportTags.ifPresent(second -> rows.add(second.policy("tags")));
        rows.add(SourceBootstrapCodec.aclAuthorizationRevision(1));
        rows.add(SourceBootstrapCodec.aclTenant(administrator.tenant(), true, List.of(), List.of(),
                new TenantQueryLimits(32, 64, 10_000, 1L << 40)));
        rows.add(SourceBootstrapCodec.sessionTenantRoster(administrator.tenant()));
        if (fileSql) {
            rows.add(SourceBootstrapCodec.aclTenant("quota-denied", true, List.of(), List.of(),
                    new TenantQueryLimits(0, 5, 100, 2L << 30)));
            rows.add(SourceBootstrapCodec.aclMember("quota-denied", "quota-denied-user"));
            rows.add(SourceBootstrapCodec.aclTenant("quota-limited", true, List.of(), List.of(),
                    new TenantQueryLimits(10, 5, 100, 2L << 30)));
            rows.add(SourceBootstrapCodec.aclMember("quota-limited", "quota-limited-user"));
            addRole(rows, administrator.principal(), "file-owner", List.of(
                    new Grant(2, "OWNER", PROFILE, List.of("*")),
                    new Grant(3, "OWNER", "SCHEMA", List.of("file_space_catalog", "default"))));
            addRole(rows, "e2e-user", "file-sql-user", List.of(
                    new Grant(4, "OWNER", "STAGE", List.of("file_space_catalog", "default", "*")),
                    new Grant(5, "CREATE_VOLUME", "SCHEMA", List.of("file_space_catalog", "default")),
                    new Grant(6, "READ_VOLUME", "SCHEMA", List.of("file_space_catalog", "default")),
                    new Grant(7, "MANAGE_VOLUME", "SCHEMA", List.of("file_space_catalog", "default"))));
            addRole(rows, "e2e-second-user", "file-sql-reader", List.of(
                    new Grant(8, "USAGE_STAGE", "STAGE", List.of("file_space_catalog", "default", "*")),
                    new Grant(9, "READ_STAGE", "STAGE", List.of("file_space_catalog", "default", "*"))));
            return List.copyOf(rows);
        }
        addRole(rows, administrator.principal(), "file-owner", export.isPresent() ? List.of(
                new Grant(2, "OWNER", PROFILE, List.of("*")),
                new Grant(3, "OWNER", "STAGE", List.of("media", "raw", "*")),
                new Grant(4, "OWNER", "CATALOG", List.of("lake"))) : ann ? List.of(
                new Grant(2, "OWNER", "SCHEMA", List.of("lake", "raw"))) : spaces ? List.of(
                new Grant(2, "OWNER", PROFILE, List.of("*")),
                new Grant(3, "OWNER", "STAGE", List.of("media", "raw", "*")),
                new Grant(4, "OWNER", "VOLUME", List.of("media", "raw", "*")))
                : List.of(new Grant(2, "OWNER", PROFILE, List.of("*"))));
        addRole(rows, "alice", READER, List.of());
        if (spaces) addRole(rows, "bob", "second-reader", List.of());
        if (metadata) {
            addRole(rows, "owner", "dataset-owner", List.of(
                    new Grant(5, "CREATE_TABLE", "SCHEMA", List.of("lake", "ml")),
                    new Grant(6, "ALTER", "SCHEMA", List.of("lake", "ml")),
                    new Grant(7, "SELECT", "SCHEMA", List.of("cat", "raw")),
                    new Grant(8, "SELECT", "SCHEMA", List.of("lake", "raw")),
                    new Grant(9, "USAGE_STAGE", "STAGE", List.of("media", "raw", "landing")),
                    new Grant(10, "READ_STAGE", "STAGE", List.of("media", "raw", "landing")),
                    new Grant(11, "READ_STORAGE_PROFILE", PROFILE, List.of(datasetStage ? "dataset-media" : "*"))));
        }
        if (datasetStage) {
            String other = "stage-http-other-tenant";
            rows.add(SourceBootstrapCodec.aclTenant(other, true, List.of(), List.of(),
                    new TenantQueryLimits(4, 4, 10_000, 1L << 30)));
            rows.add(SourceBootstrapCodec.sessionTenantRoster(other));
            addRole(rows, other, "stage-http-other-reviewer", false, "stage-foreign", List.of());
        }
        if (ann || export.isPresent()) {
            if (ann) addRole(rows, "bob", "second-reader", List.of());
            var signed = LiveManagedIcebergCatalog.rows();
            rows.addAll(signed.subList(LiveManagedIcebergCatalog.emptyCatalogRows().size(), signed.size()));
        }
        return List.copyOf(rows);
    }

    record Grant(long id, String privilege, String type, List<String> names) {
        void append(ByteArrayOutputStream grants, List<Row> rows) {
            writeU64(grants, id);
            frame(grants, utf8(privilege));
            frame(grants, utf8(type));
            for (int i = 0; i < 4; i++) {
                grants.write(i < names.size() ? 1 : 0);
                if (i < names.size()) frame(grants, utf8(names.get(i)));
            }
            grants.writeBytes(new byte[] {0, 0, 1});
            frame(grants, utf8("admin"));
            writeU64(grants, 1_700_000_000L);
            writeU32(grants, 0);
            grants.write(0);
            var key = new ByteArrayOutputStream();
            key.write(5);
            writeU64(key, id);
            var children = new ByteArrayOutputStream();
            children.writeBytes(key.toByteArray());
            writeU16(children, 0);
            rows.add(acl(key, children));
        }
    }

    static List<Row> privilegeRows(int concurrency) {
        var authority = new LiveFileAuthority(null, "privilege");
        var rows = new ArrayList<Row>();
        rows.add(SourceBootstrapCodec.aclAuthorizationRevision(1));
        rows.add(SourceBootstrapCodec.aclTenant("tenant-a", true, List.of("lake"), List.of("sales"),
                new TenantQueryLimits(concurrency, 64, 10_000, 1L << 40)));
        rows.add(SourceBootstrapCodec.sessionTenantRoster("tenant-a"));
        authority.addRole(rows, "lake-owner", "owners", List.of(
                new Grant(21, "OWNER", "CATALOG", List.of("lake")),
                new Grant(22, "OWNER", "MODEL", List.of("*"))));
        authority.addRole(rows, "alice", "delegator", List.of());
        authority.addRole(rows, "reader-user", "reader", List.of());
        authority.addRole(rows, "quoted-reader", "reader.with.dot", List.of());
        return List.copyOf(rows);
    }

    private void addRole(List<Row> rows, String principal, String role, List<Grant> privileges) {
        addRole(rows, administrator.tenant(), principal, principal.equals(administrator.principal()), role, privileges);
    }

    static void addRole(List<Row> rows, String tenant, String principal, boolean admin,
            String role, List<Grant> privileges) {
        var member = SourceBootstrapCodec.aclMember(tenant, principal);
        if (admin) {
            var payload = identity(2, tenant);
            frame(payload, utf8(principal));
            frame(payload, utf8("ADMIN"));
            member = new Row(member.relativeKey(), envelope(39, 1, 256L, payload.toByteArray()), 1, false);
        }
        rows.add(member);
        var roles = identity(3, principal);
        writeU16(roles, 1);
        frame(roles, utf8(role));
        rows.add(acl(identity(3, principal), roles));
        var grants = identity(4, role);
        writeU16(grants, privileges.size());
        privileges.forEach(grant -> grant.append(grants, rows));
        rows.add(acl(identity(4, role), grants));
    }

    boolean datasetExport() {
        return export.isPresent();
    }

    @Override
    public Optional<Row> prepareReadPolicy() {
        return export.map(LiveDatasetSource::policy);
    }

    @Override
    public void create(CoordinatorMembershipSession session, MetaRoute source, MetaRoute execution,
            MetaClient coordinator, MetaClient issuer, MetaClient provider) {
        this.member = session;
        this.source = source;
        this.execution = execution;
        this.writer = coordinator;
        this.issuer = issuer;
        var end = MetaCallDeadline.absoluteAfter(LIMIT);
        member.register(end);
        var baseline = member.readCatalogBaseline(
                new CoordinatorCatalogBaselineClient.Limits(128, 65_536, 128, 262_144), end);
        if (stage) LiveLanceTaskRegistration.requireBaseline(baseline);
        else if (ann || export.isPresent()) LiveManagedIcebergCatalog.requireBaseline(baseline);
        else assertTrue(baseline.records().isEmpty());
        member.confirmCatalogConfigPolicy(baseline, member.readCatalogConfigPolicy(baseline));
        member.markReady(baseline, end);
        export.ifPresent(sourceTable -> sourceTable.register(coordinator.managedIcebergCatalogAuthority(source)));
        exportTags.ifPresent(second -> second.registerTable(coordinator.managedIcebergCatalogAuthority(source), "tags"));
    }

    @Override
    public void verifyRestart(CoordinatorMembershipSession reader, MetaClient coordinator,
            MetaRoute route, Runnable revokeReader) {
        throw new AssertionError("COPY owns its deployment through the lifecycle participant");
    }

    /** Metadata tests use a real enrolled Worker membership and original protocol records. */
    private void serveDataset(LiveQueryHostScenario.Deployment coordinator,
            LiveQueryHostScenario.WorkerDeployment worker) throws IOException {
        var registration = RustMetaServerWorkerRegistryWatchInteropTest.workerRegistration(
                "worker-alpha", "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000011",
                worker.fixtureInventory().toByteArray()).build();
        worker.enroll().accept(registration.getIdentity());
        try (var client = new MetaClient(worker.worker())) {
            var session = client.workerMembership(worker.registry(), registration, Duration.ofSeconds(180));
            session.register(Optional.empty(), MetaCallDeadline.absoluteAfter(LIMIT));
            session.markReady(MetaCallDeadline.absoluteAfter(LIMIT));
            try {
                serve(coordinator);
            } finally {
                session.beginDrain(MetaCallDeadline.absoluteAfter(LIMIT));
                session.unregister(MetaCallDeadline.absoluteAfter(LIMIT));
            }
        }
    }

    private void serveExact(LiveQueryHostScenario.Deployment coordinator,
            LiveQueryHostScenario.WorkerDeployment worker, String[] fields) throws IOException {
        var role = org.pangrova.protocol.meta.v1.WorkerStagePreparation.newBuilder()
                .setMode(org.pangrova.protocol.meta.v1.WorkerStagePreparation.Mode.EXACT_VERSIONED)
                .setBackendScopeSha256(ByteString.copyFrom(HexFormat.of().parseHex(fields[4])))
                .setMaxSourceBytes(Long.parseLong(fields[7])).addAllowedMimeTypes("application/octet-stream");
        var registration = RustMetaServerWorkerRegistryWatchInteropTest.workerRegistration(
                fields[1], fields[2], fields[3], worker.fixtureInventory().toByteArray())
                .setHost("localhost").setHttpPort(Integer.parseInt(fields[5]))
                .setCopyTlsPort(Integer.parseInt(fields[6])).setStage(role)
                .setShuffle(org.pangrova.protocol.meta.v1.WorkerShuffleDeployment.newBuilder()
                        .setMode(org.pangrova.protocol.meta.v1.WorkerShuffleDeployment.Mode.NATIVE)).build();
        worker.enroll().accept(registration.getIdentity());
        try (var client = new MetaClient(worker.worker())) {
            var session = client.workerMembership(worker.registry(), registration, Duration.ofSeconds(180));
            session.register(Optional.empty(), MetaCallDeadline.absoluteAfter(LIMIT));
            var ready = session.markReady(MetaCallDeadline.absoluteAfter(LIMIT));
            reportStageCapacity = () -> {
                var sample = org.pangrova.protocol.meta.v1.WorkerSoftTelemetry.newBuilder()
                        .setMemoryPressure(org.pangrova.protocol.meta.v1.WorkerMemoryPressure.WORKER_MEMORY_PRESSURE_NONE)
                        .setAvailableMemoryBytes(128L << 20).setSampleSequence(1);
                var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
                var request = org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest.newBuilder()
                        .setRoute(MetaWireCodec.encodeRoute(worker.registry())).setExpected(ready.getFence())
                        .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setSample(sample).build();
                return client.reportWorkerSoftTelemetry(worker.registry(), request).hasAccepted();
            };
            try {
                serve(coordinator);
            } finally {
                session.beginDrain(MetaCallDeadline.absoluteAfter(LIMIT));
                session.unregister(MetaCallDeadline.absoluteAfter(LIMIT));
            }
        }
    }

    private void serve(LiveQueryHostScenario.Deployment deployment) throws IOException {
        deployment.enroll().accept(CoordinatorProcessIdentity.newBuilder()
                .setCoordinatorId("coordinator-one").setIncarnation("incarnation-one").build());
        if (!lance) deployment.writeFixture(replies);
        var hex = HexFormat.of();
        var commands = new DataInputStream(System.in);
        var policy = LiveTaskWindowRecovery.policy(new byte[32]).getJournalProvider().toBuilder()
                .setProviderScopeSha256(ByteString.copyFrom(hex.parseHex(journalScope)))
                .setExactKeyPrefix(PREFIX).build();
        try (var provider = deployment.connect(deployment.provider())) {
            var journal = new LiveJournalTransfer(execution, writer, provider,
                    new LocalJournalObjects(deployment.directory(), policy));
            if (lance) {
                var client = writer.sourcePublicationAuthority(source).lanceNamespaces();
                new LiveLanceNamespace(client, writer.managedIcebergCatalogAuthority(source), (sql, purpose) -> {
                    var end = MetaCallDeadline.absoluteAfter(LIMIT);
                    var workflow = MetaCallDeadline.start(end, LIMIT);
                    var admission = admit(journal, sql, end, workflow);
                    var view = LiveLanceNamespace.select(client, admission.owner(), "Exact", purpose, end, workflow);
                    var intent = new LanceNamespaceClient.Intent(admission.owner(), admission.acceptance(), view);
                    admission.attest().accept(intent.statementSha256());
                    return new LiveLanceNamespace.Pending(intent, end, workflow);
                }).verify();
                replies.writeBoolean(true);
                replies.flush();
                return;
            }
            int command;
            while ((command = commands.read()) != -1) {
                if (command == 5 && reportStageCapacity != null) {
                    replies.writeBoolean(reportStageCapacity.getAsBoolean());
                    replies.flush();
                    reportStageCapacity = null;
                    continue;
                }
                if (command == 3 || command == 4) {
                    replies.writeLong(faults(command == 4));
                    replies.flush();
                    continue;
                }
                var operation = switch (command) {
                    case 1 -> Operation.GRANT;
                    case 2 -> Operation.REVOKE;
                    default -> throw new IOException("Invalid COPY privilege command");
                };
                long revision = commands.readLong();
                var type = commands.readUTF();
                var name = commands.readUTF();
                var role = commands.readUTF();
                var privileges = Set.of(commands.readUTF().split(","));
                change(journal, operation, type, name, role, privileges, revision);
                replies.writeLong(++revision);
                replies.flush();
            }
        }
    }

    private static String digest(String text) {
        return Sha256Digests.sha256Hex(text.getBytes(StandardCharsets.UTF_8));
    }

    private long faults(boolean takeover) {
        var end = MetaCallDeadline.absoluteAfter(LIMIT);
        var owners = writer.executionOwner(execution, member.expectedPrivatePeerFence(), 8);
        String id = takeover ? "copy-http-execution" : "copy-meta-faults";
        var owner = actor(owners, id, takeover, end, MetaCallDeadline.start(end, LIMIT));
        var faults = new LiveCopyFaults(writer, source, owner, execution.authorityEpoch());
        if (takeover) {
            faults.recover();
        } else {
            faults.exercise();
        }
        return owner.anchor().fencingToken();
    }

    private SourceCatalogIntentCodec.DdlOwner actor(ExecutionOwnerClient owners, String id, boolean takeover,
            Instant deadline, MetaCallDeadline workflow) {
        ExecutionOwnerMutationRequest.Builder acquire;
        if (takeover) {
            var prior = owners.read(id, deadline).getObservation().getOwner();
            var old = prior.getAnchor();
            var expected = ExecutionExpectedOwner.newBuilder().setOwnerId(old.getOwnerId())
                    .setOwnerIncarnation(old.getOwnerIncarnation()).setFencingToken(old.getFencingToken())
                    .setVersion(prior.getVersion());
            acquire = ExecutionOwnerMutationRequest.newBuilder().setExecutionId(id)
                    .setOperationId(ByteString.copyFromUtf8("copy-http-replace"))
                    .setReplaceExpired(ExecutionReplaceExpired.newBuilder().setExpected(expected).setLeaseMillis(60_000));
        } else {
            acquire = LiveQueryJournal.tenantRequest(id).toBuilder();
            acquire.getAcquireFreshBuilder().getTenantPermitBuilder()
                    .setTenantId(administrator.tenant()).setMaxConcurrentQueries(8);
        }
        var granted = owners.begin(acquire.build(), deadline).submit();
        assertTrue(granted.hasReceipt(), granted::toString);
        var grant = granted.getReceipt().getAnchor().getAnchor();
        var anchor = new ExecutionAnchor(id, grant.getOwnerId(), grant.getOwnerIncarnation(), grant.getFencingToken(),
                MetaWireCodec.decodeInstant(grant.getAcquiredAt()), MetaWireCodec.decodeInstant(grant.getExpiresAt()));
        return (takeover ? member.requireExistingExecutionOwner(owners, anchor, workflow)
                : member.requireNewQueryOwner(owners, anchor, workflow)).owner();
    }

    private record Admission(SourceCatalogIntentCodec.DdlOwner owner, String acceptance,
                             java.util.function.Consumer<String> attest) {}

    private Admission admit(LiveJournalTransfer journal, String sql, Instant deadline, MetaCallDeadline workflow)
            throws IOException {
        String id = UUID.randomUUID().toString();
        var authenticated = Instant.now();
        var owners = writer.executionOwner(execution, member.expectedPrivatePeerFence(), 8);
        var owner = actor(owners, id, false, deadline, workflow);
        var sessions = issuer.sourceIssuerAuthority(source);
        var actor = sessions.requireIssuerActor(administrator, sessions.currentIssuerActor(deadline, workflow), workflow);
        var query = new SourceIssuerIntentCodec.FreezeQuery(actor, id, new SourceIssuerIntentCodec.Ordinary(),
                digest(sql), List.of());
        var result = sessions.freeze(query, deadline, workflow);
        var frozen = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedAdmission.class, result, result::toString);
        frozen.requireLive(workflow);
        var admission = frozen.admission();
        var event = UUID.randomUUID();
        var fields = new QueryJournalIntentCodec.EventFields(owner, administrator, digest(id),
                SourceIssuerIntentCodec.scopedRequestCommitment(query), admission.admissionSha256(),
                Optional.empty(), true, 600_000L, event, admission.admittedAt().toEpochMilli(),
                QueryJournalIntentCodec.eventAcceptanceSha256(admission.admissionSha256(), event));
        var work = new LiveCoordinatorWork(owners, deadline);
        var state = owners.read(id, deadline).getObservation().getOwner();
        var accepted = journal.publish(fields, 0, deadline, workflow, LiveJournalTransfer.Delivery.DIRECT);
        work.reserve(state, accepted.revision());
        return new Admission(owner, fields.acceptanceSha256(), statement -> {
            var subject = sessions.issueSubject(actor, frozen, authenticated, deadline, statement, deadline, workflow);
            assertInstanceOf(SourceIssuerAuthorityClient.SubjectCommitted.class, subject, subject::toString);
        });
    }

    private void change(LiveJournalTransfer journal, Operation operation, String type, String name,
            String role, Set<String> privileges, long revision) throws IOException {
        String clause = operation == Operation.GRANT ? " TO " : " FROM ";
        var profile = PROFILE.equals(type);
        String catalog = fileSql ? "file_space_catalog" : ann || stage ? "lake" : "media";
        String schema = fileSql ? "default" : "raw";
        boolean namespace = type.equals("SCHEMA");
        String target = profile ? "STORAGE PROFILE " + name : type + " " + catalog + "." + schema
                + (namespace ? "" : "." + name);
        boolean membership = type.equals("TENANT");
        String sql = membership ? operation + " " + name + clause + "TENANT " + administrator.tenant()
                : operation + " " + String.join(",", privileges.stream().sorted().toList())
                        + " ON " + target + clause + role;
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var workflow = MetaCallDeadline.start(deadline, LIMIT);
        var admission = admit(journal, sql, deadline, workflow);
        if (membership) {
            var intent = new TenantMembershipClient.Intent(admission.owner(), admission.acceptance(), administrator.tenant(),
                    administrator.principal(), revision, name, TenantMembershipClient.Action.valueOf(operation.name()));
            admission.attest().accept(intent.statementSha256());
            var changed = writer.tenantMembership(source).mutate(intent, deadline, workflow);
            var receipt = assertInstanceOf(TenantMembershipClient.Committed.class, changed, changed::toString);
            assertTrue(receipt.changed());
            assertEquals(revision + 1, receipt.authorizationRevision());
            return;
        }
        var change = new PrivilegeAuthorityClient.Change(operation, false, false, type, profile ? name : catalog,
                profile ? null : schema, profile || namespace ? null : name, privileges, Set.of(role));
        var intent = new PrivilegeAuthorityClient.Intent(admission.owner(), admission.acceptance(), administrator.tenant(),
                administrator.principal(), revision, change);
        admission.attest().accept(intent.statementSha256());
        var saved = writer.privilegeAuthority(source).mutate(intent, deadline, workflow);
        var receipt = assertInstanceOf(PrivilegeAuthorityClient.Committed.class, saved, saved::toString);
        var outcome = receipt.original().orElseThrow();
        assertEquals(privileges.size(), outcome.changedGrants());
        assertEquals(revision + 1, outcome.authorizationRevision());
    }
}
