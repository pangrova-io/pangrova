package org.pangrova.coordinator.query.statement;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDispatch;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationIssued;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Role;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;
import org.pangrova.protocol.catalog.LanceOrdinaryPlanResult;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.SecurityContext;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Clock;
import java.time.ZoneOffset;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFinalizationSequenceTest {
    private static final String ROOT = "s3://bucket/warehouse/source.lance";
    private static final String SCHEMA = "b".repeat(64);
    private static final String SCOPE = "c".repeat(64);
    private static final String BASE = "a".repeat(64);
    private static final String INTENT = "d".repeat(64);
    private static final String REQUEST = "e".repeat(64);
    private static final long MIB = 1024 * 1024;
    private static final UUID RUN = new UUID(0, 21);

    @Test
    void productionAndObservationMustJoinBeforeTheFormatReplacementAndCatalogAdoption() throws Exception {
        var f = new Fixture(false, false);
        assertThat(f.run()).isSameAs(f.snapshot);
        assertThat(f.events).containsExactly("issue:PRODUCER", "send:PRODUCER", "join:PRODUCER",
                "issue:OBSERVER", "send:OBSERVER", "join:OBSERVER", "format", "adopt");
    }

    @Test
    void aPreviouslyJoinedProducerDoesNotGetAnotherExecution() throws Exception {
        var f = new Fixture(true, false);
        assertThat(f.run()).isSameAs(f.snapshot);
        assertThat(f.events).containsExactly("issue:PRODUCER", "issue:OBSERVER", "send:OBSERVER",
                "join:OBSERVER", "format", "adopt");
    }

    @Test
    void aReplyNotFromTheOriginalRegisteredPeerCannotAdvanceTheRun() {
        var f = new Fixture(false, true);
        assertThatThrownBy(f::run).hasMessageContaining("Worker incarnation");
        assertThat(f.events).containsExactly("issue:PRODUCER", "send:PRODUCER");
    }

    @Test
    void privateTransportRejectsTheWrongIssuedEndpointBeforeContactingAnyWorker() {
        var f = new Fixture(false, false);
        var transport = new LanceFinalizationPrivateClient(HttpClient.newHttpClient(), "test-auth",
                (session, dispatch) -> { throw new AssertionError("No contact expected"); },
                Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        var incorrectEndpoint = invocation(Role.PRODUCER);
        assertThatThrownBy(() -> transport.execute(f.producer, incorrectEndpoint))
                .hasMessageContaining("exact originally issued endpoint");
        assertThatThrownBy(() -> new LanceFinalizationPrivateClient(
                HttpClient.newBuilder().followRedirects(HttpClient.Redirect.ALWAYS).build(), "test-auth",
                (session, dispatch) -> { throw new AssertionError("No contact expected"); }, Clock.systemUTC()))
                .hasMessageContaining("nonredirecting");
    }

    private static final class Fixture {
        private final ArrayList<String> events = new ArrayList<>();
        private final SourceSnapshot snapshot = snapshot();
        private final LanceFinalizationWorkers.Pair pair =
                new LanceFinalizationWorkers.Pair(target("producer", 1), target("observer", 2));
        private final LanceFinalizationSequence sequence;
        private final FinalizationDispatch producer;
        private final FinalizationDispatch observer;

        private Fixture(boolean drained, boolean differentPeer) {
            var request = request(snapshot);
            var profile = new LanceOrdinaryRewriteGroup.Profile(64, 8 * MIB, 8 * MIB, 4, 2, MIB, 0, 2, MIB, MIB,
                    64, 64, 8 * MIB, 0);
            var admission = new LanceCompactionAuthority.Admission(request.principal(),
                    new LanceOrdinaryPlanResult(INTENT, List.of()).admission(request), snapshot);
            var reservation = new SourcePublicationReservation(snapshot.table(), RUN.toString(), INTENT, manifest(INTENT),
                    Optional.of(snapshot.reference()), SCOPE);
            var owner = new ExecutionAnchor(RUN.toString(), "coordinator", "incarnation", 5, Instant.EPOCH,
                    Instant.ofEpochMilli(10));
            var write = new LanceCompactionFinalWorkerLease(owner, 1, 9, pair.producer().worker(),
                    pair.observer().worker(), Role.PRODUCER, MIB, 32 * MIB);
            var read = new LanceCompactionFinalWorkerLease(owner, 1, 9, pair.producer().worker(),
                    pair.observer().worker(), Role.OBSERVER, MIB, 32 * MIB);
            producer = new FinalizationDispatch(admission, reservation, request, profile, write,
                    pair.producer().origin().resolve("/internal"), Optional.empty());
            observer = new FinalizationDispatch(admission, reservation, request, profile, read,
                    pair.observer().origin().resolve("/internal"), Optional.of(write));
            var authority = port(LanceCompactionAuthority.class, (ignored, method, args) -> switch (method.getName()) {
                case "issueFinalization" -> {
                    var role = ((FinalizationDispatch) args[0]).lease().role();
                    events.add("issue:" + role);
                    yield new FinalizationIssued(invocation(role), drained && role == Role.PRODUCER
                            ? Optional.of(INTENT) : Optional.empty());
                }
                case "joinFinalization" -> {
                    var role = ((FinalizationDispatch) args[0]).lease().role();
                    events.add("join:" + role);
                    yield new FinalizationIssued(invocation(role), Optional.of(INTENT));
                }
                case "adoptFinalization" -> {
                    events.add("adopt");
                    yield snapshot;
                }
                default -> throw new AssertionError(method);
            });
            var format = port(LanceCompactionCatalogFormat.class, (ignored, method, args) -> {
                assertThat(method.getName()).isEqualTo("finalizationReplacement");
                events.add("format");
                return snapshot.table();
            });
            sequence = new LanceFinalizationSequence(authority, format, (binding, issued) -> {
                var role = binding.lease().role();
                events.add("send:" + role);
                var assigned = binding.lease().target();
                var peer = differentPeer ? pair.observer().worker() : assigned;
                var joined = new LanceCompactionFinalJoin(issued.invocationId(), REQUEST, assigned,
                        new LanceCompactionFinalJoin.PhysicalReads(10, 10, 1, 0, 0), outcome(role));
                return new LanceFinalizationSequence.AuthenticatedReply(peer.workerId(), peer.identity(), joined);
            });
        }

        private SourceSnapshot run() throws Exception {
            var settlements = port(CompactionMaintenance.SettlementSource.class,
                    (ignored, method, args) -> { throw new AssertionError(method); });
            return sequence.execute(pair, producer, observer, settlements, () -> {});
        }
    }

    private static LanceCompactionFinalJoin.Outcome outcome(Role role) {
        if (role == Role.PRODUCER) {
            return new LanceCompactionFinalJoin.Frozen(
                    new LanceCompactionFinalJoin.Metadata(ROOT + "/" + manifest(INTENT), 16, INTENT),
                    new LanceCompactionFinalJoin.Metadata(ROOT + "/_transactions/4-" + RUN + ".txn", 16, INTENT));
        }
        return new LanceCompactionFinalJoin.Observation(
                new LanceCompactionVerifiedClosure.Observed(5, 21, 1, BASE, SCHEMA, INTENT, INTENT, List.of(),
                        List.of(new CatalogObjectMembership.Required(ROOT + "/data/output.lance", 4))));
    }

    private static SourcePrepareInvocation invocation(Role role) {
        return new SourcePrepareInvocation(RUN.toString(), INTENT, (role == Role.PRODUCER ? "a" : "b").repeat(32),
                1, "_pangrova/maintenance/finalization/" + role.name().toLowerCase(java.util.Locale.ROOT),
                "https://registered.invalid:8443/internal", hex(REQUEST));
    }

    private static SourceSnapshot snapshot() {
        var key = new SourceTableKey("tenant", new SchemaTableName("schema", "table"));
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("source", "instance", 1), "tenant",
                "table-id", 1, ROOT, 4, manifest(BASE), hex(BASE), hex(SCHEMA), 256, "V2", BASE, 1, SCOPE);
        return new SourceSnapshot(new SourceTableState(key, "table-id", ROOT, 1, 5, 4, 21,
                hex(SCHEMA), new byte[]{1}), source);
    }

    private static CompactionPlanningRequest request(SourceSnapshot source) {
        var binding = CatalogExecutionBinding.newBuilder().setCatalogName("source").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider("lance").setConfigurationFingerprint(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(hex(SCOPE)))).build();
        var version = LanceCompactionAuthority.version("table-id", 4, 5);
        return new CompactionPlanningRequest(new ConnectorMaintenanceRun(RUN, new UUID(0, 22), "owner", 1,
                version.token()), source.table().key(), new TableIdentity("LANCE", "table-id", ROOT, SCHEMA),
                new CompactionPlan.Budget(1, 4096, 64, 8 * MIB, 32 * MIB, 8, 8 * MIB), binding,
                SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader").build(), 10);
    }

    private static String manifest(String intent) { return "_pangrova/prepared/" + intent + ".manifest"; }
    private static byte[] hex(String value) { return HexFormat.of().parseHex(value); }

    private static LanceFinalizationWorkers.Target target(String name, long value) {
        return new LanceFinalizationWorkers.Target(new LanceCompactionFinalWorkerLease.Target(name,
                new WorkerExecutionIdentity(new UUID(1, value).toString(), new UUID(2, value).toString())),
                URI.create("https://" + name + ".invalid:8443"));
    }

    private static <T> T port(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
