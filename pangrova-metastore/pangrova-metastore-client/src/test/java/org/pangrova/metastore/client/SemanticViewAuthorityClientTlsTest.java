package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.api.MetadataReadSchema;
import org.pangrova.metastore.client.SemanticViewAuthorityClient.Observation;
import org.pangrova.metastore.client.SemanticViewAuthorityClient.Scope;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.MaterializationDeclaration;
import org.pangrova.protocol.meta.v1.MaterializationDirectory;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsRequest;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsResponse;
import org.pangrova.protocol.meta.v1.ReadSemanticViewRequest;
import org.pangrova.protocol.meta.v1.ReadSemanticViewResponse;
import org.pangrova.protocol.meta.v1.ReadStreamDefinitionsRequest;
import org.pangrova.protocol.meta.v1.ReadStreamDefinitionsResponse;
import org.pangrova.protocol.meta.v1.SemanticAbsent;
import org.pangrova.protocol.meta.v1.SemanticPublicationObservation;
import org.pangrova.protocol.meta.v1.SemanticSourceTable;
import org.pangrova.protocol.meta.v1.SemanticStatusObservation;
import org.pangrova.protocol.meta.v1.SemanticStatuses;
import org.pangrova.protocol.meta.v1.SemanticTooMany;
import org.pangrova.protocol.meta.v1.SemanticVersionObservation;
import org.pangrova.protocol.meta.v1.SemanticVersionQuery;
import org.pangrova.protocol.meta.v1.SemanticViewObservation;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.StreamDefinitionPage;
import org.pangrova.protocol.meta.v1.StreamDefinitionRecord;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class SemanticViewAuthorityClientTlsTest {
    @TempDir Path temporary;
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1);
    private static final Scope SCOPE = new Scope("acme", "alice", "lake", "sales", 7);
    private static final MetadataReadSchema STATUS_SCHEMA = new MetadataReadSchema("semantic", "view-version-status", 1);
    private static final String SHA = "25".repeat(32);
    private static final Instant CREATED = Instant.now().minusSeconds(1).truncatedTo(ChronoUnit.MICROS);

    @Test
    void versionBindsScopePurposeAndCanonicalDefinitionUnderOneDeadline() throws Exception {
        try (var f = new Fixture()) {
            var api = f.client.semanticViewAuthority(ROUTE);
            var service = f.service;
            var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(15));
            var version = version();
            service.value = builder -> builder.setVersion(version);
            var budget = workflow(deadline);
            var result = assertInstanceOf(Observation.class, api.version(SCOPE, "revenue", 8,
                    SemanticVersionQuery.Purpose.CREATE, deadline, budget));
            var value = assertInstanceOf(SemanticViewAuthorityClient.Version.class, result.value());
            assertEquals("rev-1", value.definition().versionId());
            assertEquals(SHA, value.contentSha256());
            assertEquals(2, value.sources().size());
            assertEquals(SemanticVersionQuery.Purpose.CREATE, service.last.getVersion().getPurpose());
            assertEquals(7, service.last.getExpectedAuthorizationRevision());
            assertEquals("alice", service.last.getPrincipal());
            assertEquals("acme", service.last.getTenant());
            assertThrows(UnsupportedOperationException.class, value.sources()::clear);
            assertThrows(StatusRuntimeException.class, () -> budget.limit(Instant.EPOCH));
            assertThrows(StatusRuntimeException.class, result::value);

            var invalid = version.toBuilder().setValidated(false).setDiagnostic("recheck sources").build();
            service.value = builder -> builder.setVersion(invalid);
            var replay = assertInstanceOf(Observation.class, api.version(SCOPE, "revenue", 8,
                    SemanticVersionQuery.Purpose.PUBLISH, deadline, workflow(deadline)));
            assertEquals("recheck sources", assertInstanceOf(SemanticViewAuthorityClient.Version.class,
                    replay.value()).diagnostic().orElseThrow());
            assertEquals(SemanticVersionQuery.Purpose.PUBLISH, service.last.getVersion().getPurpose());

            for (var bad : List.of(version.toBuilder().setView("other"), version.toBuilder().setVersion(7),
                    version.toBuilder().setDefinitionSha256(ByteString.copyFrom(new byte[32])),
                    version.toBuilder().setDefinitionSha256(ByteString.copyFrom(HexFormat.of().parseHex("26".repeat(32)))),
                    version.toBuilder().setCanonicalDefinitionRef(reference(1_048_577)),
                    version.toBuilder().setCanonicalDefinitionRef(version.getCanonicalDefinitionRef().concat(
                            ByteString.copyFromUtf8("x"))),
                    version.toBuilder().clearValidated(), version.toBuilder().setValidated(false),
                    version.toBuilder().setDiagnostic("unexpected"), invalid.toBuilder().setDiagnostic("\u00a0"),
                    invalid.toBuilder().setDiagnostic("x".repeat(2049)),
                    version.toBuilder().clearSources(), version.toBuilder().addSources(version.getSources(1)),
                    version.toBuilder().setSources(1, table("a")))) {
                service.value = builder -> builder.setVersion(bad);
                dataLoss(() -> api.version(SCOPE, "revenue", 8, SemanticVersionQuery.Purpose.PUBLISH,
                        deadline, workflow(deadline)));
            }
        }
    }

    @Test
    void publicationAbsenceRequiresExactCurrentScopeAndRecognizedReason() throws Exception {
        try (var f = new Fixture()) {
            var api = f.client.semanticViewAuthority(ROUTE);
            var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(15));
            var service = f.service;
            var head = SemanticPublicationObservation.newBuilder().setView("revenue").setActiveVersion(8)
                    .setEpoch(2).setPublisherPrincipal("bob").setPublishedAt(MetaWireCodec.encodeInstant(CREATED)).build();
            service.value = builder -> builder.setPublication(head);
            assertEquals(2, assertInstanceOf(SemanticViewAuthorityClient.Publication.class,
                    assertInstanceOf(Observation.class, api.publication(SCOPE, "revenue", deadline, workflow(deadline)))
                            .value()).epoch());
            service.value = builder -> builder.setAbsent(SemanticAbsent.getDefaultInstance());
            assertInstanceOf(SemanticViewAuthorityClient.Absent.class, assertInstanceOf(Observation.class,
                    api.publication(SCOPE, "revenue", deadline, workflow(deadline))).value());
            for (var inject : List.<Consumer<SemanticViewObservation.Builder>>of(
                    b -> b.setAuthorizationRevision(8), b -> b.setTenant("foreign"), b -> b.setPrincipal("other"),
                    b -> b.setSchema("other"), b -> b.setCatalog("other"), b -> b.clearApplied(), b -> b.clearRoute(),
                    b -> b.setObservationExpiresAt(MetaWireCodec.encodeInstant(Instant.EPOCH)),
                    b -> b.setPublication(head.toBuilder().setEpoch(0)),
                    b -> b.setPublication(head.toBuilder().setActiveVersion(-1)),
                    b -> b.setTooMany(SemanticTooMany.getDefaultInstance()), b -> b.clearValue())) {
                service.value = builder -> inject.accept(builder.setAbsent(SemanticAbsent.getDefaultInstance()));
                dataLoss(() -> api.publication(SCOPE, "revenue", deadline, workflow(deadline)));
            }
            service.value = builder -> builder.setPublication(head).setUnknownFields(
                    com.google.protobuf.UnknownFieldSet.newBuilder().addField(99,
                            com.google.protobuf.UnknownFieldSet.Field.newBuilder()
                                    .addLengthDelimited(ByteString.copyFrom(new byte[4 * 1024 * 1024]))
                                    .build()).build());
            // gRPC cancels the RPC when its bounded response decoder rejects a frame.
            var oversized = assertThrows(StatusRuntimeException.class,
                    () -> api.publication(SCOPE, "revenue", deadline, workflow(deadline)));
            assertEquals(Status.Code.CANCELLED, oversized.getStatus().getCode());
            assertEquals(Status.Code.DATA_LOSS, Status.fromThrowable(oversized.getCause()).getCode());
            service.unavailable = SourceAuthorityUnavailable.Reason.PERMISSION_DENIED;
            assertEquals(service.unavailable, assertInstanceOf(SemanticViewAuthorityClient.Unavailable.class,
                    api.publication(SCOPE, "revenue", deadline, workflow(deadline))).reason());
            service.unavailable = SourceAuthorityUnavailable.Reason.REASON_UNSPECIFIED;
            dataLoss(() -> api.publication(SCOPE, "revenue", deadline, workflow(deadline)));
        }
    }

    @Test
    void listRequestRequiresExactVersionedSchemaIdentity() {
        var request = MetadataListRequest.semanticViewStatuses(STATUS_SCHEMA, SCOPE, 3);
        assertEquals(STATUS_SCHEMA, request.schema());
        assertThrows(IllegalArgumentException.class, () -> MetadataListRequest.semanticViewStatuses(
                new MetadataReadSchema("semantic", "view-version-status", 2), SCOPE, 3));
        assertThrows(IllegalArgumentException.class, () -> MetadataListRequest.semanticViewStatuses(
                new MetadataReadSchema("semantic", "view-summary", 1), SCOPE, 3));
    }

    private static SemanticViewAuthorityClient.ReadResult readStatuses(MetaClient client, int limit, Instant deadline) {
        return client.readList(ROUTE, MetadataListRequest.semanticViewStatuses(STATUS_SCHEMA, SCOPE, limit),
                deadline, workflow(deadline));
    }

    @Test
    void statusOrderUsesUtf8AndPublicationMustResolveToAnIncludedValidatedVersion() throws Exception {
        try (var f = new Fixture()) {
            var api = f.client.semanticViewAuthority(ROUTE);
            var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(15));
            var service = f.service;
            assertThrows(IllegalArgumentException.class, () -> readStatuses(f.client, 10001, deadline));
            assertThrows(IllegalArgumentException.class, () -> api.version(SCOPE, "*", 1,
                    SemanticVersionQuery.Purpose.CREATE, deadline, workflow(deadline)));
            assertThrows(IllegalArgumentException.class, () -> api.publication(SCOPE, "😀".repeat(128),
                    deadline, workflow(deadline)));
            var first = SemanticStatusObservation.newBuilder().setView("\ue000").setVersion(9)
                    .setCreatedAt(MetaWireCodec.encodeInstant(CREATED)).setOwnerPrincipal("bob")
                    .setValidated(false).setActiveVersion(8).setPublicationEpoch(2).build();
            var second = first.toBuilder().setVersion(8).setValidated(true).build();
            var last = first.toBuilder().setView("😀").clearActiveVersion().setPublicationEpoch(0).build();
            var all = SemanticStatuses.newBuilder().addRows(first).addRows(second).addRows(last).build();
            service.value = builder -> builder.setStatuses(all);
            var rows = assertInstanceOf(SemanticViewAuthorityClient.Statuses.class,
                    assertInstanceOf(Observation.class, readStatuses(f.client, 10000, deadline)).value());
            assertEquals(3, rows.rows().size());
            assertEquals(8, rows.rows().get(0).activeVersion().orElseThrow());
            dataLoss(() -> readStatuses(f.client, 2, deadline));
            for (var bad : List.of(all.toBuilder().removeRows(1), all.toBuilder().setRows(1, first),
                    all.toBuilder().setRows(1, second.toBuilder().setValidated(false)),
                    all.toBuilder().setRows(0, first.toBuilder().setPublicationEpoch(3)),
                    all.toBuilder().setRows(0, second).setRows(1, first),
                    all.toBuilder().setRows(2, last.toBuilder().setPublicationEpoch(3)),
                    all.toBuilder().addRows(first))) {
                service.value = builder -> builder.setStatuses(bad);
                dataLoss(() -> readStatuses(f.client, 4, deadline));
            }
            service.value = builder -> builder.setStatuses(SemanticStatuses.getDefaultInstance());
            var empty = assertInstanceOf(SemanticViewAuthorityClient.Statuses.class,
                    assertInstanceOf(Observation.class, readStatuses(f.client, 3, deadline)).value());
            assertEquals(0, empty.rows().size());
            service.value = builder -> builder.setTooMany(SemanticTooMany.getDefaultInstance());
            assertInstanceOf(SemanticViewAuthorityClient.TooMany.class, assertInstanceOf(Observation.class,
                    readStatuses(f.client, 3, deadline)).value());
            service.value = builder -> builder.setAbsent(SemanticAbsent.getDefaultInstance());
            dataLoss(() -> readStatuses(f.client, 3, deadline));
        }
    }

    @Test
    void registeredStreamListKeepsExactAndCompleteResultsAndCheckedFailure() throws Exception {
        try (var f = new Fixture()) {
            var selected = SelectedMetaScope.bind(f.client, MetaWireCodec.encodeRoute(ROUTE));
            var schema = new MetadataReadSchema("streaming", "stream-definitions", 1);
            var scope = new StreamDefinitionClient.Scope("acme", "alice", 7);
            var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(15));
            var all = MetadataListRequest.streamDefinitions(schema, scope, Optional.empty());
            assertEquals(List.of(), selected.readList(all, deadline, workflow(deadline)));
            var row = StreamDefinitionRecord.newBuilder().setName("orders-stream")
                    .setCheckpoint(ByteString.copyFrom(java.nio.ByteBuffer.allocate(16).putLong(1).putLong(2).array()))
                    .setEpoch(1).setCatalog("lake").setSchema("sales").setTable("orders")
                    .setOriginal(reference(128)).setCreatedAt(MetaWireCodec.encodeInstant(CREATED))
                    .setUpdatedAt(MetaWireCodec.encodeInstant(CREATED)).build();
            f.service.streamRows = List.of(row);
            var exact = MetadataListRequest.streamDefinitions(schema, scope, Optional.of(row.getName()));
            var point = selected.readList(exact, deadline, workflow(deadline));
            assertEquals(1, point.size());
            assertEquals(row.getName(), point.get(0).name());
            assertEquals("rev-1", point.get(0).original().versionId());
            assertEquals(SHA, point.get(0).digest());
            assertEquals(row.getName(), f.service.lastStream.getName());
            var another = row.toBuilder().setName("returns-stream")
                    .setCheckpoint(ByteString.copyFrom(java.nio.ByteBuffer.allocate(16).putLong(3).putLong(4).array()))
                    .build();
            f.service.streamRows = List.of(row, another);
            assertEquals(List.of("orders-stream", "returns-stream"),
                    selected.readList(all, deadline, workflow(deadline)).stream()
                            .map(StreamDefinitionClient.Definition::name).toList());
            assertEquals(false, f.service.lastStream.hasName());
            f.service.streamUnavailable = true;
            assertEquals("Stream read unavailable: UNAVAILABLE", assertThrows(IOException.class,
                    () -> selected.readList(all, deadline, workflow(deadline))).getMessage());
        }
    }

    @Test
    void registeredMaterializationListKeepsCompleteDirectoryAndUnavailableResult() throws Exception {
        try (var f = new Fixture()) {
            var selected = SelectedMetaScope.bind(f.client, MetaWireCodec.encodeRoute(ROUTE));
            var schema = new MetadataReadSchema("materialization", "publications", 1);
            var scope = new MaterializationAuthorityClient.Scope("acme", "alice", 7, 0);
            var request = MetadataListRequest.materializationPublications(schema, scope);
            var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(15));
            var empty = assertInstanceOf(MaterializationAuthorityClient.Observation.class,
                    selected.readList(request, deadline, workflow(deadline)));
            assertEquals(List.of(), empty.heads());
            assertEquals(List.of(), empty.declarations());
            assertEquals(5, empty.revision());

            var head = MaterializationAuthorityClientTest.head();
            var declaration = MaterializationDeclaration.newBuilder()
                    .setCatalog(head.getCatalog()).setCatalogIncarnation(head.getCatalogIncarnation())
                    .setCatalogRevision(2).setSchema(head.getSchema()).setName("next_view")
                    .setIncarnation(ByteString.copyFrom(java.nio.ByteBuffer.allocate(16).putLong(7).putLong(9).array()))
                    .setEpoch(1).setDynamicTable(true).setSuspended(false)
                    .setSchedule(org.pangrova.protocol.meta.v1.MaterializationScheduleStatus.newBuilder()
                            .setObjectEpoch(1).setScheduleVersion(1).setPhase("DISABLED"))
                    .setCreatedAt(head.getPublishedAt()).setUpdatedAt(head.getPublishedAt())
                    .setCanonicalDefinitionRef(head.getCanonicalPublicationRef()).addAllSources(head.getSourcesList())
                    .build();
            f.service.materializationDirectory = directory -> directory.addRows(head).addDeclarations(declaration);
            var observed = assertInstanceOf(MaterializationAuthorityClient.Observation.class,
                    selected.readList(request, deadline, workflow(deadline)));
            assertEquals(5, observed.revision());
            assertEquals(1, observed.heads().size());
            assertEquals(new java.util.UUID(1, 2), observed.heads().get(0).generation());
            assertEquals("exact-version", observed.heads().get(0).publication().versionId());
            assertEquals("35".repeat(32), observed.heads().get(0).contentSha256());
            assertEquals(1, observed.declarations().size());
            assertEquals(new java.util.UUID(7, 9), observed.declarations().get(0).incarnation());
            assertEquals("exact-version", observed.declarations().get(0).original().versionId());

            assertThrows(IllegalStateException.class, observed::refreshHistory);
            var name = new MaterializationAuthorityClient.Name("lake", "sales", "next_view");
            var history = MetadataListRequest.materializationRefreshHistory(schema, scope, Optional.of(name), 1000);
            dataLoss(() -> selected.readList(history, deadline, workflow(deadline)));
            var selection = new MaterializationAuthorityClient.HistorySelection(Optional.of(name), 1000,
                org.pangrova.protocol.meta.v1.MaterializationHistoryRequest.Kind.REFRESH);
            assertEquals(selection.request(), f.service.lastMaterialization.getHistory());
            var page = org.pangrova.protocol.meta.v1.MaterializationHistoryPage.newBuilder()
                    .setSelection(selection.request()).build();
            f.service.materializationDirectory = directory -> directory.addDeclarations(declaration).setHistory(page);
            var emptyHistory = assertInstanceOf(MaterializationAuthorityClient.Observation.class,
                    selected.readList(history, deadline, workflow(deadline)));
            assertEquals(List.of(), emptyHistory.refreshHistory());
            dataLoss(() -> selected.readList(request, deadline, workflow(deadline)));
            var event = org.pangrova.protocol.meta.v1.MaterializationRefreshEvent.newBuilder()
                    .setIncarnation(declaration.getIncarnation()).setAttemptId(head.getGenerationId())
                    .setDefinitionRevision(1).setRefreshKind("FULL").setTrigger("MANUAL").setState("BUILDING")
                    .setRequesting("alice").setDefiner("alice")
                    .setCreatedAt(head.getPublishedAt()).setUpdatedAt(head.getPublishedAt()).build();
            f.service.materializationDirectory = directory -> directory.addDeclarations(declaration)
                    .setHistory(page.toBuilder().addRefreshes(event));
            var loaded = assertInstanceOf(MaterializationAuthorityClient.Observation.class,
                    selected.readList(history, deadline, workflow(deadline)));
            assertEquals(name, loaded.refreshHistory().get(0).declaration().name());
            assertEquals("BUILDING", loaded.refreshHistory().get(0).state());
            for (var other : List.<Consumer<MaterializationDirectory.Builder>>of(
                    value -> value.setTenant("other"),
                    value -> value.setPrincipal("other"), value -> value.setAuthorizationRevision(8))) {
                f.service.materializationDirectory = directory -> {
                    directory.addDeclarations(declaration).setHistory(page.toBuilder().addRefreshes(event));
                    other.accept(directory);
                };
                dataLoss(() -> selected.readList(history, deadline, workflow(deadline)));
            }

            f.service.materializationUnavailable = true;
            var unavailable = assertInstanceOf(MaterializationAuthorityClient.Unavailable.class,
                    selected.readList(request, deadline, workflow(deadline)));
            assertEquals(SourceAuthorityUnavailable.Reason.UNAVAILABLE, unavailable.reason());
        }
    }

    private static void dataLoss(Runnable action) {
        assertEquals(Status.Code.DATA_LOSS,
                assertThrows(StatusRuntimeException.class, action::run).getStatus().getCode());
    }

    private static SemanticSourceTable table(String name) {
        return SemanticSourceTable.newBuilder().setCatalog("lake").setSchema("raw").setTable(name).build();
    }

    private static ByteString reference(long length) throws Exception {
        var revision = new ExactObjectRevision(StorageType.S3, "77".repeat(32), "private/view", "rev-1", length);
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            ImmutableRootRefCodec.writeObject(out, new ObjectRef(revision, SHA));
        }
        return ByteString.copyFrom(buffer.toByteArray());
    }

    private static SemanticVersionObservation version() throws Exception {
        return SemanticVersionObservation.newBuilder().setView("revenue").setVersion(8).setOwnerPrincipal("bob")
                .setCreatedAt(MetaWireCodec.encodeInstant(CREATED)).setCanonicalDefinitionRef(reference(1_048_576))
                .setDefinitionSha256(ByteString.copyFrom(HexFormat.of().parseHex(SHA)))
                .addSources(table("\ue000")).addSources(table("😀")).setValidated(true).build();
    }

    private static MetaCallDeadline workflow(Instant deadline) {
        return MetaCallDeadline.start(deadline, Duration.ofSeconds(10));
    }

    private static final class FixtureService extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        volatile ReadSemanticViewRequest last;
        volatile Consumer<SemanticViewObservation.Builder> value;
        volatile SourceAuthorityUnavailable.Reason unavailable;
        volatile ReadStreamDefinitionsRequest lastStream;
        volatile List<StreamDefinitionRecord> streamRows = List.of();
        volatile boolean streamUnavailable;
        volatile Consumer<MaterializationDirectory.Builder> materializationDirectory = directory -> {};
        volatile boolean materializationUnavailable;
        volatile ReadMaterializationPublicationsRequest lastMaterialization;

        @Override
        public void readMaterializationPublications(ReadMaterializationPublicationsRequest request,
                StreamObserver<ReadMaterializationPublicationsResponse> out) {
            var now = Instant.now();
            lastMaterialization = request;
            var result = ReadMaterializationPublicationsResponse.newBuilder();
            if (materializationUnavailable) {
                result.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE));
            } else {
                var directory = MaterializationDirectory.newBuilder().setRoute(request.getRoute())
                        .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(8))
                        .setObservedAt(MetaWireCodec.encodeInstant(now.minusMillis(1)))
                        .setObservationExpiresAt(MetaWireCodec.encodeInstant(now.plusSeconds(3)))
                        .setTenant(request.getTenant()).setPrincipal(request.getPrincipal())
                        .setAuthorizationRevision(request.getExpectedAuthorizationRevision()).setPublicationRevision(5);
                materializationDirectory.accept(directory);
                result.setObservation(directory);
            }
            out.onNext(result.build());
            out.onCompleted();
        }

        @Override
        public void readStreamDefinitions(ReadStreamDefinitionsRequest request, StreamObserver<ReadStreamDefinitionsResponse> out) {
            lastStream = request;
            var now = Instant.now();
            var result = ReadStreamDefinitionsResponse.newBuilder();
            if (streamUnavailable) {
                result.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE));
            } else {
                result.setPage(StreamDefinitionPage.newBuilder().setSelection(request)
                        .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(8))
                        .setObservedAt(MetaWireCodec.encodeInstant(now.minusMillis(1)))
                        .setObservationExpiresAt(MetaWireCodec.encodeInstant(now.plusSeconds(3)))
                        .addAllRows(streamRows));
            }
            out.onNext(result.build());
            out.onCompleted();
        }

        @Override
        public void readSemanticView(ReadSemanticViewRequest request, StreamObserver<ReadSemanticViewResponse> out) {
            last = request;
            var now = Instant.now();
            var result = ReadSemanticViewResponse.newBuilder();
            if (unavailable != null) {
                result.setUnavailable(SourceAuthorityUnavailable.newBuilder().setReason(unavailable));
            } else {
                var row = SemanticViewObservation.newBuilder().setRoute(request.getRoute())
                        .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(8))
                        .setObservedAt(MetaWireCodec.encodeInstant(now.minusMillis(1)))
                        .setObservationExpiresAt(MetaWireCodec.encodeInstant(now.plusSeconds(3)))
                        .setTenant(request.getTenant()).setPrincipal(request.getPrincipal())
                        .setCatalog(request.getCatalog()).setSchema(request.getSchema())
                        .setAuthorizationRevision(request.getExpectedAuthorizationRevision());
                value.accept(row);
                result.setObservation(row);
            }
            out.onNext(result.build());
            out.onCompleted();
        }
    }

    private final class Fixture implements AutoCloseable {
        final TestTlsAuthority authority;
        final io.grpc.Server server;
        final MetaClient client;
        final FixtureService service = new FixtureService();

        Fixture() throws Exception {
            authority = new TestTlsAuthority(temporary);
            var serverIdentity = authority.issue("meta", "localhost", false);
            var clientIdentity = authority.issue("coordinator", "localhost", false);
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).addService(service).build().start();
            client = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost",
                    new byte[]{1}, new byte[]{2},
                    authority.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(),
                    fingerprint(serverIdentity.certificateChain())));
        }

        @Override public void close() throws Exception {
            client.close();
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            authority.close();
        }
    }

    private static String fingerprint(Path path) throws Exception {
        try (var input = Files.newInputStream(path)) {
            return Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509").generateCertificate(input).getEncoded());
        }
    }
}
