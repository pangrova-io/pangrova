package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.MaterializationSchedulePage;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsRequest;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;

final class MaterializationGcOperationTest {
    private static final String ROOT = "s3://bucket/private";
    private static final String KEY = "private/metadata/seed.json";
    private static final ExactObjectRevision VERSION =
            new ExactObjectRevision(StorageType.S3, "ab".repeat(32), KEY, "original", 123);
    private static final String SHA = "ef".repeat(32);
    private static final Instant CREATED = Instant.ofEpochSecond(100, 255);
    private static final CoordinatorProcessFence HOLDER = CoordinatorProcessFence.newBuilder()
            .setIdentity(CoordinatorProcessIdentity.newBuilder().setCoordinatorId("maint").setIncarnation("one"))
            .setGeneration(6).setToken(8).build();
    private static final CurrentCoordinatorEnrollment ENROLLED = CurrentCoordinatorEnrollment.newBuilder()
            .setMemberFence(HOLDER).setIdentity(HOLDER.getIdentity()).setEnrollmentRevision(7)
            .setCertificateSha256(ByteString.copyFromUtf8("a".repeat(32))).build();
    private static final Duration BUDGET = Duration.ofSeconds(5);

    private static ByteString row(int role, SourceAuthorityMutationReceipt prior) {
        var plan = encode(out -> {
            out.write(ascii("MGC1"));
            for (String field : List.of("tenant", "catalog", "incarnation")) frame(out, ascii(field));
            out.writeLong(1);
            frame(out, ascii("schema"));
            frame(out, ascii("table"));
            for (int id = 1; id <= 3; id++) {
                out.writeLong(0);
                out.writeLong(id);
            }
            frame(out, ascii("original-refresh"));
            frame(out, ascii(ROOT));
            out.writeLong(4);
            out.writeLong(CREATED.getEpochSecond());
            out.writeInt(CREATED.getNano());
            out.writeShort(1);
            out.writeByte(role);
            frame(out, ascii("s3://bucket/" + KEY));
            ImmutableRootRefCodec.writeObject(out, new ObjectRef(VERSION, SHA));
        });
        return ByteString.copyFrom(encode(out -> {
            out.writeByte(prior == null ? 1 : 2);
            frame(out, plan);
            if (prior != null) {
                prior.getOperationId().writeTo(out);
                out.writeLong(prior.getAppliedRevision());
                prior.getMaterializationGcSha256().writeTo(out);
            }
        }));
    }

    @Test
    void rejectsEarlyOrMalformedPlansAndWrongOriginalIssue() {
        var at = CREATED.plus(Duration.ofDays(1));
        var valid = row(1, null);
        assertEquals(VERSION, MaterializationGcPlan.read(valid, at).original().revision());
        assertThrows(IllegalArgumentException.class, () -> MaterializationGcPlan.read(valid, at.minusNanos(1)));
        assertThrows(IllegalArgumentException.class, () -> MaterializationGcPlan.read(row(3, null), at));
        assertThrows(IllegalArgumentException.class, () ->
                MaterializationGcPlan.read(valid.concat(ByteString.copyFromUtf8("x")), at));
        var changed = SourceAuthorityMutationReceipt.newBuilder().setAppliedRevision(5)
                .setOperationId(ENROLLED.getCertificateSha256())
                .setMaterializationGcSha256(ENROLLED.getCertificateSha256()).build();
        assertThrows(IllegalArgumentException.class, () -> MaterializationGcPlan.read(row(2, changed), at));
    }

    @Test
    void lostEntryReplyOnlyResolvesThenObservesOriginalAbsence() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.loseEntry = true;
            var operation = fixture.next();
            assertThrows(IllegalStateException.class, () -> operation.execute(ENROLLED, () -> {},
                    check -> fail(), check -> fail()));
            assertEquals(fixture.calls, fixture.resolved);
            assertEquals(1, fixture.calls.size());
            fixture.next().execute(ENROLLED, () -> {}, check -> fail(), check -> Optional.empty());
            assertEquals(1, fixture.calls.size());
            fixture.next().execute(ENROLLED, () -> {}, check -> fail(),
                    check -> Optional.of(absent(ExactObjectReclaimObservation.ALREADY_ABSENT)));
            assertEquals(2, fixture.calls.size());
            assertEquals(2, fixture.calls.get(1).getMaterializationGc().getCanonicalOriginalBody().byteAt(0));
        }
    }

    @Test
    void crossPurposePagesAndChangedEvidenceNeverSettle() throws Exception {
        try (var fixture = new Fixture()) {
            var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
            assertThrows(StatusRuntimeException.class, () -> fixture.reader.read(Optional.empty(), 1,
                    deadline, MetaCallDeadline.start(deadline, BUDGET)));
            var operation = fixture.next();
            var writes = new AtomicInteger();
            assertThrows(StatusRuntimeException.class, () -> operation.execute(ENROLLED, () -> {}, check -> {
                writes.incrementAndGet();
                return new ExactObjectReclaimEvidence(VERSION, "ff".repeat(32),
                        ExactObjectReclaimObservation.AFTER_DELETE_REQUEST, ExactObjectAbsenceReason.NO_SUCH_VERSION);
            }, check -> fail()));
            assertEquals(1, writes.get());
            assertThrows(StatusRuntimeException.class, () -> operation.execute(ENROLLED, () -> {},
                    check -> fail(), check -> fail()));
            assertEquals(1, fixture.calls.size());
        }
    }

    @Test
    void staleLeaderAndReplayedEntryNeitherGrantNorRepeatRemoval() throws Exception {
        try (var fixture = new Fixture()) {
            var stale = ENROLLED.toBuilder().setMemberFence(HOLDER.toBuilder().setToken(9)).build();
            var operation = fixture.next();
            assertThrows(IllegalArgumentException.class, () -> operation.execute(stale, () -> {},
                    check -> fail(), check -> fail()));
            assertEquals(0, fixture.calls.size());
            fixture.receiptOnly = true;
            var current = fixture.next();
            assertThrows(IllegalStateException.class, () -> current.execute(ENROLLED, () -> {},
                    check -> fail(), check -> fail()));
            var recovery = fixture.next();
            assertThrows(IllegalArgumentException.class, () -> recovery.execute(stale, () -> {},
                    check -> fail(), check -> fail()));
            assertEquals(1, fixture.calls.size());
        }
    }

    @Test
    void onlyFreshEntryCanDeleteAndAnAckLossOnlyResolves() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.loseAck = true;
            var operation = fixture.next();
            var writes = new AtomicInteger();
            operation.execute(ENROLLED, () -> {}, check -> {
                check.run();
                writes.incrementAndGet();
                return absent(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            }, check -> fail());
            assertEquals(1, writes.get());
            assertEquals(2, fixture.calls.size());
            assertEquals(List.of(fixture.calls.get(1)), fixture.resolved);
            // Same original as meta-protocol/source/materialization/gc.rs.
            assertEquals("86fefcbcfb47007048a74868e7c9b7e76a33d22ee2905392caf7e130effe7687",
                    SourceAuthorityChecks.digest(fixture.issued.getOperationId()));
            assertEquals("3db10940a3f8d87f8a5ee1d1a19c301e227cbecdf31450fd7bbfd990d5e24fdb",
                    SourceAuthorityChecks.digest(fixture.issued.getMaterializationGcSha256()));
            assertEquals("285812a7349876fde3a927225ffda6cc5c7435abebb689a53a20834e996b45f6",
                    SourceAuthorityChecks.digest(fixture.latest.getOperationId()));
            assertEquals("4a13ab5b94826a44bb4d5d130a8a1ba1a15b89baaa05525884031d6083dfbaa2",
                    SourceAuthorityChecks.digest(fixture.latest.getMaterializationGcSha256()));
        }
    }

    private static ExactObjectReclaimEvidence absent(ExactObjectReclaimObservation observation) {
        return new ExactObjectReclaimEvidence(VERSION, SHA, observation, ExactObjectAbsenceReason.NO_SUCH_VERSION);
    }

    private static final class Fixture extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase
            implements AutoCloseable {
        private final io.grpc.Server server;
        private final io.grpc.ManagedChannel channel;
        private final MaterializationScheduleReader reader;
        private final List<SourceAuthorityMutationRequest> calls = new ArrayList<>();
        private final List<SourceAuthorityMutationRequest> resolved = new ArrayList<>();
        private SourceAuthorityMutationReceipt issued;
        private SourceAuthorityMutationReceipt latest;
        private boolean receiptOnly;
        private boolean loseEntry;
        private boolean loseAck;

        Fixture() throws Exception {
            String name = InProcessServerBuilder.generateName();
            server = InProcessServerBuilder.forName(name).directExecutor().addService(this).build().start();
            channel = InProcessChannelBuilder.forName(name).directExecutor().build();
            reader = new MaterializationScheduleReader(channel, ReadRoute.getDefaultInstance(), HOLDER, 7);
        }

        MaterializationGcOperation next() {
            var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
            var page = reader.readCleanup(Optional.empty(), deadline, MetaCallDeadline.start(deadline, BUDGET));
            return assertInstanceOf(MaterializationScheduleReader.CleanupPage.class, page).candidate().orElseThrow();
        }

        @Override
        public void readMaterializationPublications(ReadMaterializationPublicationsRequest request,
                StreamObserver<ReadMaterializationPublicationsResponse> out) {
            var now = Instant.now();
            var page = MaterializationSchedulePage.newBuilder().setRoute(request.getRoute()).setHolder(HOLDER)
                    .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(10))
                    .setObservedAt(MetaWireCodec.encodeInstant(now))
                    .setObservationExpiresAt(MetaWireCodec.encodeInstant(now.plusSeconds(3)))
                    .setEpoch(7).setAuthorizationRevision(3).setCollectGarbage(true)
                    .setLastVisited(ByteString.copyFromUtf8("deferral")).setComplete(true).addGcRows(row(1, issued));
            out.onNext(ReadMaterializationPublicationsResponse.newBuilder().setSchedulePage(page).build());
            out.onCompleted();
        }

        @Override
        public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            calls.add(request);
            var body = request.getMaterializationGc().getCanonicalOriginalBody();
            boolean enter = body.byteAt(0) == 1;
            latest = SourceAuthorityMutationReceipt.newBuilder().setOriginalDeadline(request.getAbsoluteDeadline())
                    .setOperationId(request.getOperationId()).setIntentSha256(request.getIntentSha256())
                    .setAppliedRevision(enter ? 8 : 9).setMaterializationGcSha256(ByteString.copyFrom(
                            hash(ascii("PANGROVA-META-MATERIALIZATION-GC-V17\0"), body.toByteArray()))).build();
            if (enter) issued = latest;
            if (enter ? loseEntry : loseAck) {
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            var response = SourceAuthorityMutationResponse.newBuilder();
            if (enter && !receiptOnly) response.setEntered(SourceAuthorityEntered.newBuilder()
                    .setKind(SourceAuthorityEntered.Kind.NATIVE_PROVIDER).setReceipt(latest));
            else response.setReceipt(latest);
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void resolveSourceAuthority(ResolveSourceAuthorityRequest request,
                StreamObserver<ResolveSourceAuthorityResponse> out) {
            resolved.add(request.getOriginal());
            out.onNext(ResolveSourceAuthorityResponse.newBuilder().setReceipt(latest).build());
            out.onCompleted();
        }

        @Override
        public void close() {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }
}
