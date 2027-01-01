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
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.api.MetadataReadSchema;
import org.pangrova.metastore.api.MetadataWriteSchema;
import org.pangrova.metastore.client.QualityResultAuthorityClient.ReadResult;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Committed;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Create;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Cursor;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Drop;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Intent;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Page;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Severity;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Unavailable;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CommittedQualityResult;
import org.pangrova.protocol.meta.v1.QualityResultObservation;
import org.pangrova.protocol.meta.v1.QualityWriteMeasurement;
import org.pangrova.protocol.meta.v1.ReadQualityResultRequest;
import org.pangrova.protocol.meta.v1.ReadQualityResultResponse;
import org.pangrova.protocol.meta.v1.SourceQualityResultOutcome;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.ReadScheduledQualityRulesRequest;
import org.pangrova.protocol.meta.v1.ReadScheduledQualityRulesResponse;
import org.pangrova.protocol.meta.v1.ScheduledQualityRule;
import org.pangrova.protocol.meta.v1.ScheduledQualityRulesObservation;
import org.pangrova.protocol.meta.v1.QualityRuleObservation;
import org.pangrova.protocol.meta.v1.QualityRulesObservation;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadQualityRulesRequest;
import org.pangrova.protocol.meta.v1.ReadQualityRulesResponse;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadWriteQualityRulesRequest;
import org.pangrova.protocol.meta.v1.ReadWriteQualityRulesResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceQualityAuditOutcome;
import org.pangrova.protocol.meta.v1.SourceQualityRuleOutcome;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class QualityRuleAuthorityClientTlsTest {
    @TempDir Path temporary;
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1);
    private static final Scope SCOPE = new Scope("tenant", "alice", 7, "lake", "inc", "sales", "orders",
            UUID.fromString("01234567-89ab-cdef-0123-456789abcdef"));
    private static final Instant CREATED = Instant.now().minusSeconds(1).truncatedTo(ChronoUnit.MICROS);

    private static final CoordinatorProcessFence HOLDER = CoordinatorProcessFence.newBuilder()
            .setIdentity(CoordinatorProcessIdentity.newBuilder().setCoordinatorId("maint").setIncarnation("one"))
            .setGeneration(3).setToken(7).build();

    @Test
    void writeProjectionIsBoundToAnExactExecutionAndBothCountsAreRequired() throws Exception {
        try (var fixture = new Fixture()) {
            var client = SelectedMetaScope.bind(fixture.client, MetaWireCodec.encodeRoute(ROUTE))
                    .qualityResultAuthority();
            var source = fixture.service;
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(20));
            var proof = QualityWriteMeasurement.newBuilder().setRuleRevision(10).setCommittedRevision(11)
                    .setCommittedAt(MetaWireCodec.encodeInstant(CREATED)).setTotalRows(5).setFailedRows(2).build();
            source.audit = row -> row.setWriteMeasurement(proof);
            var observed = assertInstanceOf(ReadResult.WriteMeasurement.class,
                    client.readWriteMeasurement(SCOPE, 3, "write", 9, end, workflow(end)));
            assertEquals(10, observed.ruleRevision());
            assertEquals(11, observed.committedRevision());
            assertEquals(CREATED, observed.committedAt());
            assertEquals(5, observed.totalRows());
            assertEquals(2, observed.failedRows());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.read(SCOPE, 3, "write", 9, end, workflow(end))).getStatus().getCode());
            List<Consumer<QualityResultObservation.Builder>> invalid = List.of(
                    row -> row.getSelectionBuilder().setWriteMeasurement(false),
                    row -> row.getSelectionBuilder().setPrincipal("other"),
                    row -> row.getSelectionBuilder().setExecutionId("other"),
                    row -> row.getSelectionBuilder().setRuleId(10),
                    row -> row.getWriteMeasurementBuilder().clearTotalRows(),
                    row -> row.getWriteMeasurementBuilder().clearFailedRows(),
                    row -> row.getWriteMeasurementBuilder().setFailedRows(-1),
                    row -> row.getWriteMeasurementBuilder().setFailedRows(6),
                    row -> row.getWriteMeasurementBuilder().setRuleRevision(8),
                    row -> row.getWriteMeasurementBuilder().setCommittedRevision(10),
                    row -> row.getWriteMeasurementBuilder().setCommittedRevision(13),
                    row -> row.getWriteMeasurementBuilder().setCommittedAt(
                            MetaWireCodec.encodeInstant(Instant.now().plusSeconds(10))),
                    row -> row.setAbsent(true), row -> row.setPendingRevision(9),
                    row -> row.setCommitted(CommittedQualityResult.getDefaultInstance()));
            for (var corrupt : invalid) {
                source.audit = row -> {
                    row.setWriteMeasurement(proof);
                    corrupt.accept(row);
                };
                var failure = assertThrows(StatusRuntimeException.class,
                        () -> client.readWriteMeasurement(SCOPE, 3, "write", 9, end, workflow(end)));
                assertEquals(Status.Code.DATA_LOSS, failure.getStatus().getCode());
            }
            source.audit = row -> row.setPendingRevision(11);
            assertInstanceOf(ReadResult.Pending.class,
                    client.readWriteMeasurement(SCOPE, 3, "write", 9, end, workflow(end)));
            source.unavailable = SourceAuthorityUnavailable.Reason.PERMISSION_DENIED;
            assertEquals(new ReadResult.Unavailable(source.unavailable),
                    client.readWriteMeasurement(SCOPE, 3, "write", 9, end, workflow(end)));
        }
    }

    @Test
    void readsOnlyTheExactPublishedMeasurementAndNeverResumesAnIncompleteTransfer() throws Exception {
        try (var fixture = new Fixture()) {
            var client = SelectedMetaScope.bind(fixture.client, MetaWireCodec.encodeRoute(ROUTE))
                    .qualityResultAuthority();
            var source = fixture.service;
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(20));
            var event = QualityResultAuthorityClient.eventSha256("tenant", "run", 7, List.of(4L, 7L));
            String content = "ab".repeat(32);
            String key = "private/governance/quality/" + event + "/" + content + ".bin";
            var original = new ExactObjectRevision(StorageType.S3, "45".repeat(32), key, "version", 1024);
            var bytes = SourceCatalogIntentCodec.encode(out ->
                    ImmutableRootRefCodec.writeObject(out, new ObjectRef(original, content)));
            var marker = ByteString.copyFromUtf8("a".repeat(32));
            var receipt = SourceAuthorityMutationReceipt.newBuilder()
                    .setOperationId(QualityResultIntentCodec.operation(event, 5)).setIntentSha256(marker)
                    .setOriginalDeadline(MetaWireCodec.encodeInstant(end)).setAppliedRevision(9)
                    .setQualityResult(SourceQualityResultOutcome.newBuilder().setAction(5)
                            .setStartSha256(marker).setCommittedAt(MetaWireCodec.encodeInstant(CREATED))
                            .setEventSha256(ByteString.copyFrom(SourceCatalogIntentCodec.digestBytes(event)))
                            .setContentSha256(ByteString.copyFrom(SourceCatalogIntentCodec.digestBytes(content))));
            var committed = CommittedQualityResult.newBuilder().setReceipt(receipt)
                    .setRuleRevision(7).addAllRuleIds(List.of(4L, 7L))
                    .setCanonicalObjectRef(ByteString.copyFrom(bytes)).setAcceptanceSha256(marker).setSourceSha256(marker);
            source.audit = row -> row.setCommitted(committed);
            var observed = assertInstanceOf(ReadResult.Committed.class,
                    client.read(SCOPE, 3, "run", 4, end, workflow(end)));
            assertEquals(original, observed.original());
            assertEquals(List.of(4L, 7L), observed.ruleIds());
            assertEquals(7, observed.ruleRevision());
            assertEquals(receipt.build(), assertInstanceOf(ReadResult.Committed.class,
                    client.read(SCOPE, 3, "run", 7, end, workflow(end))).receipt());
            assertEquals(receipt.build(), observed.receipt());
            source.audit = row -> row.setPendingRevision(8);
            assertInstanceOf(ReadResult.Pending.class, client.read(SCOPE, 3, "run", 4, end, workflow(end)));
            source.audit = row -> row.setAbsent(true);
            assertInstanceOf(ReadResult.Absent.class, client.read(SCOPE, 3, "run", 4, end, workflow(end)));
            List<Consumer<QualityResultObservation.Builder>> invalid = List.of(
                    row -> row.setAbsent(false), row -> row.setPendingRevision(4), row -> row.setPendingRevision(13),
                    row -> row.getSelectionBuilder().setRuleId(7), row -> row.getSelectionBuilder().setPrincipal("bob"),
                    row -> row.getSelectionBuilder().setExecutionId("other"), row -> row.clearRoute(),
                    row -> row.setCommitted(committed.clone().clearCanonicalObjectRef()),
                    row -> row.setCommitted(committed.clone().clearRuleIds()),
                    row -> row.setCommitted(committed.clone().setRuleIds(0, 3)),
                    row -> row.setCommitted(committed.clone().setRuleIds(1, 4)),
                    row -> row.setCommitted(committed.clone().setRuleRevision(8)),
                    row -> row.setCommitted(committed.clone().clearSourceSha256()),
                    row -> row.setCommitted(committed.clone().clearAcceptanceSha256()),
                    row -> row.setCommitted(committed.clone().setReceipt(receipt.clone().setAppliedRevision(13))),
                    row -> row.setCommitted(committed.clone().setReceipt(receipt.clone().setOperationId(marker))));
            for (var corrupt : invalid) {
                source.audit = row -> {
                    row.setCommitted(committed);
                    corrupt.accept(row);
                };
                var failure = assertThrows(StatusRuntimeException.class,
                        () -> client.read(SCOPE, 3, "run", 4, end, workflow(end)));
                assertEquals(Status.Code.DATA_LOSS, failure.getStatus().getCode());
            }
            source.unavailable = SourceAuthorityUnavailable.Reason.PERMISSION_DENIED;
            assertEquals(new ReadResult.Unavailable(source.unavailable),
                    client.read(SCOPE, 3, "run", 4, end, workflow(end)));
        }
    }

    @Test
    void scheduledPagesBindTheTermAndNeverPassMissingRowsOffAsDeleted() throws Exception {
        try (var fixture = new Fixture()) {
            var source = fixture.service;
            var reader = fixture.api().schedules(HOLDER, 8);
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(15));
            var horizon = assertInstanceOf(QualityScheduleReader.Page.class, reader.horizon(end, workflow(end)));
            assertEquals(12, horizon.horizon());
            assertEquals(0, horizon.lastVisited());
            assertFalse(source.discovery.hasThrough());
            assertTrue(source.discovery.hasAfter() && source.discovery.hasLimit());
            source.schedule = page -> page.addObservedIds(4).addObservedIds(7)
                    .addRows(scheduled(7)).setLastVisited(7);
            var found = assertInstanceOf(QualityScheduleReader.Page.class, reader.page(1, 10, 2, end, workflow(end)));
            assertEquals(List.of(4L, 7L), found.observedIds());
            assertEquals(7, found.lastVisited());
            assertEquals(1, found.rows().size());
            assertEquals(SCOPE, found.rows().get(0).scope());
            assertEquals(7, found.rows().get(0).rule().ruleId());
            assertEquals(HOLDER, source.discovery.getHolder());
            assertEquals(8, source.discovery.getEpoch());
            source.schedule = page -> page.addObservedIds(7).addRows(scheduled(7));
            var exact = assertInstanceOf(QualityScheduleReader.Page.class, reader.page(6, 7, 1, end, workflow(end)));
            assertEquals(found.rows(), exact.rows());
            source.schedule = page -> {};
            var empty = assertInstanceOf(QualityScheduleReader.Page.class, reader.page(7, 10, 2, end, workflow(end)));
            assertEquals(10, empty.lastVisited());
            source.unavailable = SourceAuthorityUnavailable.Reason.PERMISSION_DENIED;
            assertInstanceOf(QualityScheduleReader.Unavailable.class, reader.page(7, 10, 2, end, workflow(end)));
            assertThrows(IllegalArgumentException.class, () -> reader.page(0, 10, 17, end, workflow(end)));
            assertThrows(IllegalArgumentException.class, () -> reader.page(7, 7, 1, end, workflow(end)));
        }
    }

    @Test
    void rejectsChangedTermForgedProgressAndInvalidScheduleRows() throws Exception {
        try (var fixture = new Fixture()) {
            var reader = fixture.api().schedules(HOLDER, 8);
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(15));
            for (var corrupt : List.<Consumer<ScheduledQualityRulesObservation.Builder>>of(
                    page -> page.clearAfter(), page -> page.setEpoch(9),
                    page -> page.setHolder(HOLDER.toBuilder().setToken(8)), page -> page.setHorizon(11),
                    page -> page.clearAuthorizationRevision(), page -> page.setLastVisited(8),
                    page -> page.addObservedIds(1), page -> page.addObservedIds(11),
                    page -> page.addObservedIds(4).addObservedIds(4),
                    page -> page.addObservedIds(3).addObservedIds(7),
                    page -> page.addRows(scheduled(7)),
                    page -> page.addObservedIds(4).addRows(scheduled(5)),
                    page -> page.addObservedIds(4).addRows(scheduled(4).clearTableUuid()),
                    page -> page.addObservedIds(4).addRows(scheduled(4).setRule(row("check", 4))),
                    page -> page.addObservedIds(4).addObservedIds(10).addRows(scheduled(10)).addRows(scheduled(4)))) {
                fixture.service.schedule = corrupt;
                var failure = assertThrows(StatusRuntimeException.class,
                        () -> reader.page(1, 10, 2, end, workflow(end)));
                assertEquals(Status.Code.DATA_LOSS, failure.getStatus().getCode());
            }
        }
    }

    private static ScheduledQualityRule.Builder scheduled(long id) {
        return ScheduledQualityRule.newBuilder().setTenant(SCOPE.tenant()).setPrincipal(SCOPE.principal())
                .setCatalog(SCOPE.catalog()).setCatalogIncarnation(SCOPE.catalogIncarnation()).setCatalogRevision(3)
                .setSchema(SCOPE.schema()).setTable(SCOPE.table())
                .setTableUuid(ByteString.copyFrom(java.util.HexFormat.of().parseHex("0123456789abcdef0123456789abcdef")))
                .setRule(row("check", id).setSchedule("0 * * * *"));
    }

    @Test
    void unavailableRuleAuthorityCannotBecomeAnEmptyListingOrMissingRule() throws Exception {
        try (var fixture = new Fixture()) {
            var selected = SelectedMetaScope.bind(fixture.client, MetaWireCodec.encodeRoute(ROUTE));
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(10));
            for (var reason : List.of(SourceAuthorityUnavailable.Reason.NO_QUORUM,
                    SourceAuthorityUnavailable.Reason.ARCHIVE_UNAVAILABLE,
                    SourceAuthorityUnavailable.Reason.CAPACITY,
                    SourceAuthorityUnavailable.Reason.PERMISSION_DENIED)) {
                fixture.service.unavailable = reason;
                var page = readRules(selected, Optional.empty(), 1, end, workflow(end));
                assertEquals(reason, assertInstanceOf(Unavailable.class, page).reason());
                var lookup = getRule(selected, "mine", end, workflow(end));
                assertEquals(reason, assertInstanceOf(Unavailable.class, lookup).reason());
            }
        }
    }

    @Test
    void failedWriteGateNeverEmitsAnInventedMeasurementOrAnEmptyPermit() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.api();
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(10));
            var anchor = new ExecutionAnchor("quality", "coord", "inc", 3, CREATED, end.plusSeconds(30));
            var original = new WriteQualityRules.Original(new DdlOwner(anchor, fixture.local, 1),
                    "21".repeat(32), SCOPE, 11, 3, "22".repeat(32));
            for (var reason : List.of(SourceAuthorityUnavailable.Reason.NO_QUORUM,
                    SourceAuthorityUnavailable.Reason.PERMISSION_DENIED)) {
                fixture.service.unavailable = reason;
                var failure = assertThrows(IllegalStateException.class,
                        () -> client.writeRules(original, end, workflow(end)));
                assertTrue(failure.getMessage().contains(reason.name()));
                assertEquals(0, fixture.service.mutations.get());
            }
        }
    }

    @Test
    void exactLookupDoesNotAcceptNeighboursOrPagination() throws Exception {
        try (var fixture = new Fixture()) {
            var selected = SelectedMetaScope.bind(fixture.client, MetaWireCodec.encodeRoute(ROUTE));
            var service = fixture.service;
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(10));
            service.value = page -> page.addRows(row("mine", 9));
            var found = assertInstanceOf(Page.class, getRule(selected, "mine", end, workflow(end)));
            assertEquals(9, found.rows().get(0).ruleId());
            assertEquals(10, found.ruleRevision());
            assertEquals(service.lastPageExpiry, MetaWireCodec.encodeInstant(found.expiresAt()));
            assertTrue(found.next().isEmpty());
            assertEquals("mine", service.last.getExactName());
            assertEquals(1, service.last.getLimit());
            assertFalse(service.last.hasAfterName());
            assertFalse(service.last.hasExpectedRuleRevision());
            service.value = page -> page.clearRows();
            var empty = assertInstanceOf(Page.class, getRule(selected, "missing", end, workflow(end)));
            assertTrue(empty.rows().isEmpty());
            service.value = page -> page.addRows(row("other", 9));
            assertThrows(StatusRuntimeException.class, () -> getRule(selected, "mine", end, workflow(end)));
            service.value = page -> page.addRows(row("mine", 9)).setNextName("mine");
            assertThrows(StatusRuntimeException.class, () -> getRule(selected, "mine", end, workflow(end)));
        }
    }

    private static QualityRuleAuthorityClient.ReadResult getRule(SelectedMetaScope selected, String name,
            Instant deadline, MetaCallDeadline workflow) {
        return selected.get(MetadataGetRequest.qualityRule(new MetadataReadSchema("quality", "rule", 1),
                SCOPE, 2, name), deadline, workflow);
    }

    @Test
    void resolvesOnlyAnAuthorizedIdentityWithoutAcceptingCallerIdsOrRules() throws Exception {
        try (var fixture = new Fixture()) {
            var client = SelectedMetaScope.bind(fixture.client, MetaWireCodec.encodeRoute(ROUTE)).qualityRuleAuthority();
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(20));
            java.util.function.Supplier<QualityRuleAuthorityClient.IdentityResult> lookup = () ->
                    client.resolveTable(SCOPE.tenant(), SCOPE.principal(), SCOPE.authorizationRevision(),
                            SCOPE.catalog(), SCOPE.catalogIncarnation(), 2, SCOPE.schema(), SCOPE.table(),
                            end, workflow(end));
            var id = QualityRuleAuthorityClient.selection(MetaWireCodec.encodeRoute(ROUTE), SCOPE, 2, 1, end)
                    .getTableUuid();
            Consumer<QualityRulesObservation.Builder> valid = row -> row.setTableUuid(id).setRuleRevision(0);
            fixture.service.value = valid;
            assertEquals(SCOPE, assertInstanceOf(QualityRuleAuthorityClient.TableIdentity.class, lookup.get()).scope());
            var selector = fixture.service.last;
            assertTrue(selector.getResolveTableIdentity());
            assertTrue(selector.getTableUuid().isEmpty());
            assertEquals(0, selector.getLimit());
            List<Consumer<QualityRulesObservation.Builder>> invalid = List.of(
                    row -> row.setTenant("another"), row -> row.setTable("other"),
                    row -> row.setCatalogRevision(3), row -> row.setAuthorizationRevision(0),
                    row -> row.clearTableUuid(), row -> row.setTableUuid(ByteString.copyFrom(new byte[16])),
                    row -> row.setRuleRevision(7), row -> row.setNextName("rule"),
                    row -> row.addRows(QualityRuleObservation.getDefaultInstance()));
            for (var changed : invalid) {
                fixture.service.value = valid.andThen(changed);
                var failure = assertThrows(StatusRuntimeException.class, lookup::get);
                assertEquals(Status.Code.DATA_LOSS, failure.getStatus().getCode());
            }
        }
    }

    @Test
    void readBindsTableOwnerAndImmutablePageRevisionInUtf8Order() throws Exception {
        try (var fixture = new Fixture()) {
            var selected = SelectedMetaScope.bind(fixture.client, MetaWireCodec.encodeRoute(ROUTE));
            var service = fixture.service;
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(10));
            var budget = workflow(end);
            service.value = page -> page.addRows(row("\ue000", 9)).addRows(row("😀", 8)).setNextName("😀");
            var first = assertInstanceOf(Page.class, readRules(selected, Optional.empty(), 2, end, budget));
            assertFalse(service.last.hasAfterName());
            assertFalse(service.last.hasExpectedRuleRevision());
            assertEquals(new Cursor("😀", 10), first.next().orElseThrow());
            assertEquals(Severity.WARNING, first.rows().get(0).definition().severity());
            assertEquals(service.lastPageExpiry, MetaWireCodec.encodeInstant(first.expiresAt()));
            assertThrows(UnsupportedOperationException.class, first.rows()::clear);
            service.value = page -> page.addRows(row("😁", 10));
            var second = assertInstanceOf(Page.class, readRules(selected, first.next(), 2, end, workflow(end)));
            assertEquals(10, second.ruleRevision());
            assertEquals(service.lastPageExpiry, MetaWireCodec.encodeInstant(second.expiresAt()));
            assertEquals("😀", service.last.getAfterName());
            assertEquals(10, service.last.getExpectedRuleRevision());
            assertTrue(second.next().isEmpty());
            service.value = page -> page.setRuleRevision(0);
            var empty = assertInstanceOf(Page.class, readRules(selected, Optional.empty(), 1, end, workflow(end)));
            assertEquals(0, empty.ruleRevision());
            assertTrue(empty.rows().isEmpty());
            service.unavailable = SourceAuthorityUnavailable.Reason.PERMISSION_DENIED;
            var denied = readRules(selected, first.next(), 1, end, workflow(end));
            assertEquals(service.unavailable, assertInstanceOf(Unavailable.class, denied).reason());
            for (int size : List.of(0, 65)) {
                assertThrows(IllegalArgumentException.class,
                        () -> readRules(selected, Optional.empty(), size, end, workflow(end)));
            }
        }
    }

    private static QualityRuleAuthorityClient.ReadResult readRules(SelectedMetaScope selected, Optional<Cursor> after,
            int limit, Instant deadline, MetaCallDeadline workflow) {
        return selected.readPage(MetadataPageRequest.qualityRules(
                new MetadataReadSchema("quality", "rules", 1), SCOPE, 2, after, limit), deadline, workflow);
    }

    @Test
    void rejectsStaleIdentityAcrossWritesSkippedCursorsAndMalformedRows() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.api();
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(20));
            var cursor = Optional.of(new Cursor("a", 10));
            List<Consumer<QualityRulesObservation.Builder>> changes = List.of(
                    page -> page.setPrincipal("bob"), page -> page.setTenant("other"), page -> page.setSchema("raw"),
                    page -> page.setCatalog("other"), page -> page.setCatalogIncarnation("recreated"),
                    page -> page.setCatalogRevision(4), page -> page.setTable("altered"), page -> page.clearTableUuid(),
                    page -> page.setAuthorizationRevision(9), page -> page.setRuleRevision(11),
                    page -> page.setNextName("b"), page -> page.addRows(row("b", 9)).setNextName("b"),
                    page -> page.addRows(row("b", 9)).addRows(row("c", 10)).setNextName("d"),
                    page -> page.addRows(row("b", 9)).addRows(row("c", 9)),
                    page -> page.addRows(row("😀", 8)).addRows(row("\ue000", 9)),
                    page -> page.addRows(row("a", 8)), page -> page.addRows(row("b", 11)),
                    page -> page.addRows(row("b", 9).setSeverity(0)), page -> page.addRows(row("b", 8).clearCreatedAt()),
                    page -> page.addRows(row("c", 7).setMessage(" ")), page -> page.clearObservationExpiresAt(),
                    page -> page.clearApplied(), page -> page.clearRoute(),
                    page -> page.addRows(row("b", 1)).addRows(row("c", 2)).addRows(row("d", 3)));
            for (var change : changes) {
                fixture.service.value = change;
                var failure = assertThrows(StatusRuntimeException.class,
                        () -> client.read(SCOPE, 2, cursor, 2, end, workflow(end)));
                assertEquals(Status.Code.DATA_LOSS, failure.getStatus().getCode());
            }
        }
    }

    @Test
    void resolveUsesOnlyTheOriginalRequestWhenAReplyIsLost() throws Exception {
        try (var fixture = new Fixture()) {
            var selected = SelectedMetaScope.bind(fixture.client, MetaWireCodec.encodeRoute(ROUTE));
            var schema = new MetadataWriteSchema("quality", "rule-definition", 1);
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(10));
            var anchor = new ExecutionAnchor("quality", "coord", "inc", 3, CREATED, end.plusSeconds(30));
            var action = new Create("id", "id > 0", Severity.WARNING, Optional.empty(), Optional.empty());
            var foreign = new Intent(new DdlOwner(anchor, "19".repeat(32), 1), "21".repeat(32), SCOPE, action);
            assertEquals(Status.Code.PERMISSION_DENIED, assertThrows(StatusRuntimeException.class,
                    () -> selected.write(MetadataWriteRequest.qualityRuleDefinition(schema, foreign, end),
                            workflow(end))).getStatus().getCode());
            var intent = new Intent(new DdlOwner(anchor, fixture.local, 1), "21".repeat(32), SCOPE, action);
            var command = MetadataWriteRequest.qualityRuleDefinition(schema, intent, end);
            assertEquals(schema, command.schema());
            assertEquals(end, command.originalDeadline());
            fixture.service.lostReply = Status.ABORTED;
            var committed = assertInstanceOf(Committed.class, selected.write(command, workflow(end)));
            assertEquals(9, committed.receipt().getQualityRule().getRuleId());
            assertEquals(1, fixture.service.mutations.get());
            assertEquals(1, fixture.service.resolutions.get());
            assertEquals(fixture.service.original, fixture.service.lookup.getOriginal());
            assertFalse(MetaWireCodec.decodeInstant(fixture.service.lookup.getStatusDeadline()).isAfter(end));
            var status = end.plusSeconds(1);
            var original = selected.resolveWrite(command, status, workflow(status));
            assertEquals(9, assertInstanceOf(Committed.class, original).receipt().getQualityRule().getRuleId());
            assertEquals(fixture.service.original, fixture.service.lookup.getOriginal());
            assertEquals(status, MetaWireCodec.decodeInstant(fixture.service.lookup.getStatusDeadline()));
            assertEquals(1, fixture.service.mutations.get());
            assertEquals(2, fixture.service.resolutions.get());
            var drop = new Intent(intent.owner(), intent.acceptanceSha256(), SCOPE, new Drop("id", 9));
            var result = selected.write(MetadataWriteRequest.qualityRuleDefinition(schema, drop, end), workflow(end));
            assertEquals(10, assertInstanceOf(Committed.class, result).receipt().getAppliedRevision());
            assertEquals(2, fixture.service.mutations.get());
            assertEquals(2, fixture.service.resolutions.get());
        }
    }

    private static Intent createRule(Fixture fixture, String queryId, Instant end) {
        var anchor = new ExecutionAnchor(queryId, "coord", "inc", 3, CREATED, end.plusSeconds(30));
        var action = new Create("id", "id > 0", Severity.WARNING, Optional.empty(), Optional.empty());
        return new Intent(new DdlOwner(anchor, fixture.local, 1), "21".repeat(32), SCOPE, action);
    }

    @Test
    void deadlineResolvesOnceAndPermissionDenialIsFinal() throws Exception {
        try (var fixture = new Fixture()) {
            var selected = SelectedMetaScope.bind(fixture.client, MetaWireCodec.encodeRoute(ROUTE));
            var schema = new MetadataWriteSchema("quality", "rule-definition", 1);
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(10));
            var source = fixture.service;
            source.unavailable = SourceAuthorityUnavailable.Reason.DEADLINE;
            var first = MetadataWriteRequest.qualityRuleDefinition(schema, createRule(fixture, "first", end), end);
            var result = selected.write(first, workflow(end));
            assertEquals(9, assertInstanceOf(Committed.class, result).receipt().getAppliedRevision());
            assertEquals(source.original, source.lookup.getOriginal());
            assertEquals(1, source.mutations.get());
            assertEquals(1, source.resolutions.get());

            source.unavailable = SourceAuthorityUnavailable.Reason.PERMISSION_DENIED;
            var denied = MetadataWriteRequest.qualityRuleDefinition(schema, createRule(fixture, "denied", end), end);
            var rejected = selected.write(denied, workflow(end));
            assertEquals(source.unavailable, assertInstanceOf(QualityRuleAuthorityClient.Unavailable.class, rejected)
                    .reason());
            assertEquals(2, source.mutations.get());
            assertEquals(1, source.resolutions.get());

            source.unavailable = SourceAuthorityUnavailable.Reason.UNAVAILABLE;
            source.lookupUnavailable = true;
            var pending = MetadataWriteRequest.qualityRuleDefinition(schema, createRule(fixture, "pending", end), end);
            assertThrows(IllegalStateException.class, () -> selected.write(pending, workflow(end)));
            assertEquals(source.original, source.lookup.getOriginal());
            assertEquals(3, source.mutations.get());
            assertEquals(2, source.resolutions.get());
        }
    }

    private static QualityRuleObservation.Builder row(String name, long id) {
        return QualityRuleObservation.newBuilder().setRuleName(name).setRuleId(id).setExpression("id > 0")
                .setCreatedAt(MetaWireCodec.encodeInstant(CREATED)).setSeverity(2);
    }

    private static MetaCallDeadline workflow(Instant deadline) {
        return MetaCallDeadline.start(deadline, Duration.ofSeconds(20));
    }

    @Test
    void lostTimerAuditAcknowledgementResolvesOneIdenticalOriginalOverMutualTls() throws Exception {
        try (var fixture = new Fixture()) {
            var client = fixture.api();
            var source = fixture.service;
            var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(15));
            var enrollment = CurrentCoordinatorEnrollment.newBuilder().setIdentity(HOLDER.getIdentity())
                    .setCertificateSha256(ByteString.copyFrom(SourceCatalogIntentCodec.digestBytes(fixture.local)))
                    .setEnrollmentRevision(7).build();
            var report = QualityScheduleAudit.Report.UNCONFIRMED;
            var when = CREATED.truncatedTo(ChronoUnit.SECONDS);
            assertThrows(StatusRuntimeException.class, () -> client.observeSchedule(HOLDER, 3,
                    enrollment.toBuilder().clearCertificateSha256().build(), "tenant", SCOPE.tableUuid(),
                    5, when, report, deadline, workflow(deadline)));
            assertEquals(0, source.mutations.get());
            var receipt = client.observeSchedule(HOLDER, 3, enrollment, "tenant", SCOPE.tableUuid(),
                    5, when, report, deadline, workflow(deadline));
            assertEquals(QualityScheduleAudit.Observation.PENDING, receipt.observation());
            assertEquals(1, source.mutations.get());
            assertEquals(source.original, source.lookup.getOriginal());
            assertEquals(46, source.original.getQualityAudit().getKind());
        }
    }

    private static final class FixtureService extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        volatile ReadQualityRulesRequest last;
        volatile org.pangrova.protocol.meta.v1.AnchorInstant lastPageExpiry;
        volatile Consumer<QualityRulesObservation.Builder> value;
        volatile SourceAuthorityUnavailable.Reason unavailable;
        volatile SourceAuthorityMutationRequest original;
        volatile ResolveSourceAuthorityRequest lookup;
        volatile boolean lookupUnavailable;
        volatile Status lostReply = Status.UNAVAILABLE;
        final AtomicInteger mutations = new AtomicInteger();
        final AtomicInteger resolutions = new AtomicInteger();

        volatile Consumer<ScheduledQualityRulesObservation.Builder> schedule = page -> {};
        volatile ReadScheduledQualityRulesRequest discovery;

        volatile Consumer<QualityResultObservation.Builder> audit;

        @Override
        public void readWriteQualityRules(ReadWriteQualityRulesRequest request,
                StreamObserver<ReadWriteQualityRulesResponse> out) {
            out.onNext(ReadWriteQualityRulesResponse.newBuilder().setUnavailable(
                    SourceAuthorityUnavailable.newBuilder().setReason(unavailable)).build());
            out.onCompleted();
        }

        @Override
        public void readQualityResult(ReadQualityResultRequest request, StreamObserver<ReadQualityResultResponse> out) {
            var response = ReadQualityResultResponse.newBuilder();
            if (unavailable != null) {
                response.setUnavailable(SourceAuthorityUnavailable.newBuilder().setReason(unavailable));
            } else {
                var now = Instant.now();
                var row = QualityResultObservation.newBuilder().setSelection(request).setRoute(request.getRoute())
                        .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(12))
                        .setObservedAt(MetaWireCodec.encodeInstant(now.minusMillis(1)))
                        .setObservationExpiresAt(MetaWireCodec.encodeInstant(now.plusSeconds(3)));
                audit.accept(row);
                response.setObservation(row);
            }
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void readScheduledQualityRules(ReadScheduledQualityRulesRequest request,
                StreamObserver<ReadScheduledQualityRulesResponse> out) {
            discovery = request;
            var now = Instant.now();
            var result = ReadScheduledQualityRulesResponse.newBuilder();
            if (unavailable != null) {
                result.setUnavailable(SourceAuthorityUnavailable.newBuilder().setReason(unavailable));
            } else {
                var page = ScheduledQualityRulesObservation.newBuilder().setRoute(request.getRoute())
                        .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(12))
                        .setObservedAt(MetaWireCodec.encodeInstant(now.minusMillis(1)))
                        .setObservationExpiresAt(MetaWireCodec.encodeInstant(now.plusSeconds(3)))
                        .setHolder(request.getHolder()).setEpoch(request.getEpoch()).setAfter(request.getAfter())
                        .setHorizon(request.hasThrough() ? request.getThrough() : 12)
                        .setLastVisited(request.getThrough()).setAuthorizationRevision(7);
                schedule.accept(page);
                result.setObservation(page);
            }
            out.onNext(result.build());
            out.onCompleted();
        }

        @Override
        public void readQualityRules(ReadQualityRulesRequest request, StreamObserver<ReadQualityRulesResponse> out) {
            last = request;
            var now = Instant.now();
            var result = ReadQualityRulesResponse.newBuilder();
            if (unavailable != null) {
                result.setUnavailable(SourceAuthorityUnavailable.newBuilder().setReason(unavailable));
            } else {
                var page = QualityRulesObservation.newBuilder().setRoute(request.getRoute())
                        .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(12))
                        .setObservedAt(MetaWireCodec.encodeInstant(now.minusMillis(1)))
                        .setObservationExpiresAt(MetaWireCodec.encodeInstant(now.plusSeconds(3)))
                        .setTenant(request.getTenant()).setPrincipal(request.getPrincipal())
                        .setCatalog(request.getCatalog()).setSchema(request.getSchema()).setTable(request.getTable())
                        .setCatalogIncarnation(request.getCatalogIncarnation()).setTableUuid(request.getTableUuid())
                        .setCatalogRevision(request.getCatalogRevision()).setRuleRevision(10)
                        .setAuthorizationRevision(request.getExpectedAuthorizationRevision());
                value.accept(page);
                lastPageExpiry = page.getObservationExpiresAt();
                result.setObservation(page);
            }
            out.onNext(result.build());
            out.onCompleted();
        }

        @Override
        public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            int attempt = mutations.incrementAndGet();
            if (unavailable != null) {
                original = request;
                out.onNext(SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder().setReason(unavailable)).build());
                out.onCompleted();
                return;
            }
            if (attempt == 1) {
                original = request;
                out.onError(lostReply.asRuntimeException());
                return;
            }
            out.onNext(SourceAuthorityMutationResponse.newBuilder().setReceipt(receipt(request, 2, 10)).build());
            out.onCompleted();
        }

        @Override
        public void resolveSourceAuthority(ResolveSourceAuthorityRequest request,
                StreamObserver<ResolveSourceAuthorityResponse> out) {
            resolutions.incrementAndGet();
            lookup = request;
            if (lookupUnavailable) {
                out.onNext(ResolveSourceAuthorityResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder().setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE))
                        .build());
                out.onCompleted();
                return;
            }
            var resolved = receipt(original, 1, 9);
            if (original.hasQualityAudit()) {
                var at = CREATED.truncatedTo(ChronoUnit.SECONDS);
                var key = SourceIssuerIntentCodec.scheduledRunKey("tenant", 5, at);
                resolved = resolved.toBuilder().setQualityAudit(SourceQualityAuditOutcome.newBuilder()
                        .setOccurrenceSha256(ByteString.copyFrom(SourceCatalogIntentCodec.digestBytes(key)))
                        .setEpoch(3).setRuleId(5).setScheduledEpochSecond(at.getEpochSecond())
                        .setReport(2).setObserved(5).setEvidenceRevision(8)
                        .setObservedAt(MetaWireCodec.encodeInstant(CREATED))).build();
            }
            out.onNext(ResolveSourceAuthorityResponse.newBuilder().setReceipt(resolved).build());
            out.onCompleted();
        }

        private static SourceAuthorityMutationReceipt receipt(SourceAuthorityMutationRequest request,
                int action, long revision) {
            return SourceAuthorityMutationReceipt.newBuilder().setIntentSha256(request.getIntentSha256())
                    .setOperationId(request.getOperationId()).setAppliedRevision(revision)
                    .setOriginalDeadline(request.getAbsoluteDeadline()).setQualityRule(SourceQualityRuleOutcome.newBuilder()
                            .setAction(action).setRuleId(9).setCommittedAt(MetaWireCodec.encodeInstant(CREATED))).build();
        }
    }

    private final class Fixture implements AutoCloseable {
        final TestTlsAuthority authority;
        final io.grpc.Server server;
        final MetaClient client;
        final FixtureService service = new FixtureService();
        final String local;

        QualityRuleAuthorityClient api() {
            return SelectedMetaScope.bind(client, MetaWireCodec.encodeRoute(ROUTE)).qualityRuleAuthority();
        }

        Fixture() throws Exception {
            authority = new TestTlsAuthority(temporary);
            var serverIdentity = authority.issue("meta", "localhost", false);
            var clientIdentity = authority.issue("coordinator", "localhost", false);
            local = fingerprint(clientIdentity.certificateChain());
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
