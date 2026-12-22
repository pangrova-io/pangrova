package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.LanceCompactionIndexCandidate;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceOriginalSourceInventory;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import javax.sql.DataSource;

class JdbcIndexedLanceFinalizationIntegrationTest {
    private static final int MIB = 1024 * 1024;
    private static final String ROOT = "s3://fixture/records.lance";
    private static final String HASH = "a".repeat(64);
    private static final String SCHEMA = "0".repeat(64);
    private static final UUID RUN = UUID.randomUUID();
    private static final Instant NOW = Instant.now();

    private static String prepared(String hash) {
        return "_pangrova/prepared/" + hash + ".manifest";
    }

    private static LanceCompactionFinalWorkerLease.Target worker(String name, int id) {
        return new LanceCompactionFinalWorkerLease.Target(
                name,
                new WorkerExecutionIdentity(
                        new UUID(1, id).toString(), new UUID(2, id).toString()));
    }

    private static void reject(Callable f, String message) throws Exception {
        try {
            f.run();
        } catch (IllegalArgumentException | IllegalStateException e) {
            if (!e.getMessage().contains(message)) throw e;
            return;
        }
        throw new AssertionError("Expected denial: " + message);
    }

    @FunctionalInterface
    interface Callable {
        void run() throws Exception;
    }

    @Test
    void originalIndexedProducerDrainAndObserverIssuanceAreIdempotent() throws Exception {
        verify(MigratedPostgres.create());
    }

    /**
     * Real database journal, with a deterministic pre-verified physical-slot fixture and no Native
     * execution.
     */
    static void verify(DataSource db) throws Exception {
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            var f = fixture();
            var location = f.location();
            var scope = f.scope();
            var intent = f.intent();
            var reservation = f.reservation();
            var id = f.identity();
            var indexed = f.source();
            var owner = f.producer().lease().owner();
            var producer = f.producer();
            var observer = f.observer();
            var lease = producer.lease();
            var obs = observer.lease();
            var p = lease.target();
            var pb = f.producerDigest();
            var obb = f.observerDigest();
            try (var insert =
                    c.prepareStatement(
                            """
                                    INSERT INTO managed_source_publications(
                                        fingerprint,execution_id,catalog_name,catalog_incarnation,
                                        catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,
                                        generation,base_revision,
                                        base_version,state,manifest_relative_path,published_version,schema_sha256,
                                        intent_owner_id,intent_owner_incarnation,intent_owner_token,
                                        exact_revision_scope_sha256)
                                        VALUES(?,?,'lake','instance',1,'tenant','schema','table','table',?,
                                        1,7,4,'PREPARING',?,5,?,
                                            'coordinator','incarnation',1,?)
                            """)) {
                insert.setString(1, intent);
                insert.setString(2, RUN.toString());
                insert.setString(3, ROOT);
                insert.setString(4, prepared(intent));
                insert.setBytes(5, new byte[32]);
                insert.setString(6, scope.namespaceId());
                insert.executeUpdate();
            }
            var a =
                    JdbcLanceFinalizationInvocations.issue(
                            c,
                            reservation,
                            owner,
                            lease,
                            producer.privateEndpoint().toString(),
                            pb,
                            Optional.empty(),
                            () -> {
                                throw new AssertionError("Producer queried observer roster");
                            });
            reject(
                    () ->
                            JdbcLanceFinalizationInvocations.issue(
                                    c,
                                    reservation,
                                    owner,
                                    obs,
                                    observer.privateEndpoint().toString(),
                                    obb,
                                    Optional.of(pb),
                                    () -> {
                                        throw new AssertionError(
                                                "Observer queried roster before producer joined");
                                    }),
                    "joined producer");
            var successor = UUID.randomUUID();
            var frozen =
                    new LanceCompactionFinalJoin.Frozen(
                            new LanceCompactionFinalJoin.Metadata(id.manifestUri(), 32, HASH),
                            new LanceCompactionFinalJoin.Metadata(id.transactionUri(), 16, SCHEMA),
                            new LanceCompactionFinalJoin.RemappedIndex(
                                    successor,
                                    1,
                                    List.of(
                                            new MaintenanceStageObjectAuthority.Output(
                                                    ROOT
                                                            + "/_indices/"
                                                            + successor
                                                            + "/pages.lance",
                                                    7,
                                                    HASH))));
            var proposal =
                    LanceCompactionIndexCandidate.freeze(
                                    indexed, id, successor, 1, frozen.index().members())
                            .complete(frozen.manifest(), frozen.transaction());
            var full =
                    proposal.outputs().stream()
                            .map(
                                    o -> {
                                        var target =
                                                location.exactTarget(
                                                        o.uri().substring(ROOT.length() + 1),
                                                        o.bytes());
                                        return new MaintenanceStageObjectAuthority.Recorded(
                                                new MaintenanceStageObjectAuthority.Slot(
                                                        UUID.randomUUID(), intent, o, target),
                                                CatalogWriteObjectState.VERIFIED,
                                                Optional.of(
                                                        target.acknowledged("fixture-version")));
                                    })
                            .toList();
            var stored = new AtomicReference<>(full.subList(0, 2));
            var physical = readOnlySlots(stored);
            var publication =
                    new LanceCompactionAuthority.FinalPublication(
                            reservation, NOW, physical, stored::get);
            var reply =
                    new LanceCompactionFinalJoin(
                            a.issuance().invocationId(),
                            HexFormat.of().formatHex(pb),
                            p,
                            new LanceCompactionFinalJoin.PhysicalReads(64, 64, 3, 0, 0),
                            frozen);
            reject(
                    () ->
                            JdbcLanceFinalizationInvocations.joinIndexedProducer(
                                    c, producer, owner, pb, indexed, publication, reply, p),
                    "slot roster");
            if (JdbcLanceFinalizationInvocations.reopen(c, reservation, owner, lease.role())
                    .orElseThrow()
                    .joined()
                    .isPresent()) throw new AssertionError("Partial roster drained the producer");
            var ack = new ArrayList<>(full);
            var slot = full.get(0);
            ack.set(
                    0,
                    new MaintenanceStageObjectAuthority.Recorded(
                            slot.slot(), CatalogWriteObjectState.ACKNOWLEDGED, slot.revision()));
            stored.set(ack);
            reject(
                    () ->
                            JdbcLanceFinalizationInvocations.joinIndexedProducer(
                                    c, producer, owner, pb, indexed, publication, reply, p),
                    "verified slots");
            stored.set(full);
            var done =
                    JdbcLanceFinalizationInvocations.joinIndexedProducer(
                            c, producer, owner, pb, indexed, publication, reply, p);
            var replay =
                    JdbcLanceFinalizationInvocations.joinIndexedProducer(
                            c, producer, owner, pb, indexed, publication, reply, p);
            if (!Arrays.equals(done.joined().orElseThrow(), replay.joined().orElseThrow())) {
                throw new AssertionError("Join replay changed");
            }
            Runnable verify =
                    () ->
                            JdbcLanceFinalizationInvocations.requireIndexedProducerOutputs(
                                    indexed, publication, lease);
            var next =
                    JdbcLanceFinalizationInvocations.issue(
                            c,
                            reservation,
                            owner,
                            obs,
                            observer.privateEndpoint().toString(),
                            obb,
                            Optional.of(pb),
                            verify);
            var nextReplay =
                    JdbcLanceFinalizationInvocations.issue(
                            c,
                            reservation,
                            owner,
                            obs,
                            observer.privateEndpoint().toString(),
                            obb,
                            Optional.of(pb),
                            verify);
            if (!next.issuance().invocationId().equals(nextReplay.issuance().invocationId())
                    || nextReplay.joined().isPresent()) {
                throw new AssertionError("Observer replay changed its unacknowledged issuance");
            }
            stored.set(ack);
            reject(
                    () ->
                            JdbcLanceFinalizationInvocations.issue(
                                    c,
                                    reservation,
                                    owner,
                                    obs,
                                    observer.privateEndpoint().toString(),
                                    obb,
                                    Optional.of(pb),
                                    verify),
                    "verified slots");
            stored.set(full);
            var exact = physical.verifiedOutputs().stream()
                    .sorted(java.util.Comparator.comparing(CatalogObjectMembership.ExactReceipt::uri))
                    .toList();
            var observed = new LanceCompactionVerifiedClosure.Observed(
                    5, 21, 1, SCHEMA, SCHEMA, HASH, SCHEMA, List.of(),
                    List.of(new CatalogObjectMembership.Required(ROOT + "/data/rewrite.lance", 8)));
            var independentlyObserved = new LanceCompactionFinalJoin(next.issuance().invocationId(),
                    HexFormat.of().formatHex(obb), obs.target(),
                    new LanceCompactionFinalJoin.PhysicalReads(64, 64, 3, 0, 0),
                    new LanceCompactionFinalJoin.Observation(observed,
                            new LanceCompactionFinalJoin.ObservedIndex(successor, 1, exact)));
            var beforePublication = c.setSavepoint();
            var joined = JdbcLanceFinalizationInvocations.joinIndexedObserver(
                    c, observer, owner, obb, indexed, publication, independentlyObserved, obs.target());
            if (joined.joined().isEmpty()) throw new AssertionError("Exact original observer did not join");
            c.rollback(beforePublication);
            if (JdbcLanceFinalizationInvocations.reopen(c, reservation, owner, obs.role()).orElseThrow()
                    .joined().isPresent()) {
                throw new AssertionError("Observer join survived rollback of its publication transaction");
            }
            var joinedRetry = JdbcLanceFinalizationInvocations.joinIndexedObserver(
                    c, observer, owner, obb, indexed, publication, independentlyObserved, obs.target());
            if (!Arrays.equals(joined.joined().orElseThrow(), joinedRetry.joined().orElseThrow())) {
                throw new AssertionError("Recovered original observer response drifted");
            }
            if (JdbcAcceptedLanceIndex.selectRemappedField(c, reservation.base().key(),
                    reservation.baseSnapshot().orElseThrow(), "id").isPresent()) {
                throw new AssertionError("A joined observer without an accepted publication enabled indexed reads");
            }
            c.rollback();
        }
    }

    private record Fixture(ObjectLocation location, CatalogObjectMembership.Scope scope, String intent,
            SourcePublicationReservation reservation, LanceCompactionAuthority.FinalIdentity identity,
            LanceCompactionAuthority.StageSource source, LanceCompactionAuthority.FinalizationDispatch producer,
            LanceCompactionAuthority.FinalizationDispatch observer, byte[] producerDigest, byte[] observerDigest) {}

    private static Fixture fixture() throws java.io.IOException {
        var location =
                ObjectLocation.forRoot(
                        AcceptedSourceSnapshot.REVISION_PROFILE,
                        StorageType.S3,
                        ROOT,
                        "https://s3.example.invalid",
                        "us-east-1",
                        Map.of(),
                        Map.of());
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), ROOT);
        var deployment = new SourceCatalogDeployment("lake", "instance", 1);
        var catalog =
                CatalogExecutionBinding.newBuilder()
                        .setCatalogName(deployment.catalog())
                        .setCatalogIncarnationId(deployment.incarnation())
                        .setCatalogRevision(deployment.revision())
                        .setConnectorProvider("lance")
                        .setConfigurationFingerprint(
                                Checksum.newBuilder()
                                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                                        .setDigest(ByteString.copyFrom(new byte[32])))
                        .build();
        var baseId = "b".repeat(64);
        var intent = org.pangrova.common.crypto.Sha256Digests.sha256Hex(RUN.toString());
        var reference =
                new AcceptedSourceSnapshot(
                        deployment,
                        "tenant",
                        "table",
                        1,
                        ROOT,
                        4,
                        prepared(baseId),
                        new byte[32],
                        new byte[32],
                        32,
                        "V2",
                        baseId,
                        1,
                        location.revisionScopeSha256());
        var key = new SourceTableKey("tenant", new SchemaTableName("schema", "table"));
        var before =
                new SourceTableState(
                        key, "table", ROOT, 1, 7, 4, 21, new byte[32], new byte[] {1});
        var version = LanceCompactionAuthority.version("table", 4, 7);
        var run =
                new ConnectorMaintenanceRun(
                        UUID.randomUUID(), RUN, "owner", 1, version.token());
        var table = new TableIdentity("LANCE", "table", ROOT, SCHEMA);
        var budget = new CompactionPlan.Budget(1, 4096, 64, 32L * MIB, 32L * MIB, 8, 32L * MIB);
        var request =
                new CompactionPlanningRequest(
                        run,
                        key,
                        table,
                        budget,
                        catalog,
                        SecurityContext.newBuilder()
                                .setTenantId("tenant")
                                .setPrincipal("reader")
                                .build(),
                        NOW.plusSeconds(30).toEpochMilli());
        var plan = new CompactionPlan(run, table, version, HASH, budget);
        var admission =
                new LanceCompactionAuthority.Admission(
                        "reader", plan, new SourceSnapshot(before, reference));
        var reservation =
                new SourcePublicationReservation(
                        before,
                        RUN.toString(),
                        intent,
                        prepared(intent),
                        Optional.of(reference),
                        scope.namespaceId());
        var id = LanceCompactionAuthority.FinalIdentity.from(reservation, NOW);
        var old = UUID.randomUUID();
        var oldPath = "_indices/" + old + "/pages.lance";
        var oldIndex =
                new CatalogObjectMembership.ExactReceipt(
                        ROOT + "/" + oldPath,
                        location.exactTarget(oldPath, 7).acknowledged("fixture-old"),
                        HASH);
        var digest =
                CatalogObjectMembership.verifyExact(
                                scope,
                                List.of(new CatalogObjectMembership.Required(oldIndex.uri(), 7))
                                        .iterator(),
                                List.of(oldIndex).iterator())
                        .digest(scope);
        var closure =
                new AcceptedSourceClosure(
                        SourceRetentionIdentity.from(reference),
                        new CatalogObjectMembership.ExactReceipt(
                                ROOT + "/" + prepared(baseId),
                                location.exactTarget(prepared(baseId), 32)
                                        .acknowledged("fixture-base"),
                                SCHEMA),
                        1,
                        digest);
        var original =
                LanceCompactionAuthority.StageSource.complete(
                        reference, request, closure, List.of(oldIndex));
        var wire = LanceOriginalSourceInventory.from(original);
        var contributor =
                new LanceCompactionAuthority.StageSource.BTreeContributor(old, 1, digest);
        var indexed =
                new LanceOriginalSourceInventory(
                                wire.accepted(),
                                wire.receipts(),
                                wire.membershipSha256(),
                                contributor)
                        .reopen(request);
        var owner =
                new ExecutionAnchor(
                        RUN.toString(),
                        "coordinator",
                        "incarnation",
                        1,
                        NOW,
                        NOW.plusSeconds(60));
        var p = worker("producer", 2);
        var ob = worker("observer", 3);
        var lease =
                new LanceCompactionFinalWorkerLease(
                        owner,
                        1,
                        request.deadlineEpochMs(),
                        p,
                        ob,
                        LanceFinalizationRole.PRODUCER,
                        MIB,
                        32 * MIB,
                        contributor,
                        4096);
        var obs =
                new LanceCompactionFinalWorkerLease(
                        owner,
                        1,
                        request.deadlineEpochMs(),
                        p,
                        ob,
                        LanceFinalizationRole.OBSERVER,
                        MIB,
                        32 * MIB,
                        contributor);
        var profile =
                new LanceOrdinaryRewriteGroup.Profile(
                        64, 4096, 4096, 16, 4, 4096, 0, 4, 1024, 1024, 4, 64, 4096, 0);
        var producer =
                new LanceCompactionAuthority.FinalizationDispatch(
                        admission,
                        reservation,
                        request,
                        profile,
                        lease,
                        URI.create(
                                "https://producer.invalid:8443"
                                        + LanceCompactionFinalCommand.PATH),
                        Optional.empty());
        var observer =
                new LanceCompactionAuthority.FinalizationDispatch(
                        admission,
                        reservation,
                        request,
                        profile,
                        obs,
                        URI.create(
                                "https://observer.invalid:8443"
                                        + LanceCompactionFinalCommand.PATH),
                        Optional.of(lease));
        var pb =
                HexFormat.of().parseHex(lease.digest(request, admission, id, indexed, profile));
        var obb = HexFormat.of().parseHex(obs.digest(request, admission, id, indexed, profile));
        return new Fixture(location, scope, intent, reservation, id, indexed, producer, observer, pb, obb);
    }

    private static MaintenanceStageObjectAuthority.Session readOnlySlots(
            AtomicReference<List<MaintenanceStageObjectAuthority.Recorded>> stored) {
        var type = MaintenanceStageObjectAuthority.Session.class;
        return type.cast(java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "requireActive" -> null;
                    case "verifiedOutputs" -> stored.get().stream().map(row -> new CatalogObjectMembership.ExactReceipt(
                            row.slot().output().uri(), row.revision().orElseThrow(), row.slot().output().sha256()))
                            .toList();
                    default -> throw new AssertionError("Read-only original receipt fixture expected: " + method);
                }));
    }
}
