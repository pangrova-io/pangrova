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
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogState;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogType;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogUse;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogDraft;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogProjection;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DraftIntent;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.ProviderActor;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Start;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FreezeQuery;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Issuer;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Ordinary;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.ScheduledQuality;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.ScheduledRun;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Session;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CatalogConfigTransferObservation;
import org.pangrova.protocol.meta.v1.CatalogConfigTransferReadPurpose;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.CurrentSourceActorObservation;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorResponse;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.ReadCatalogConfigTransferRequest;
import org.pangrova.protocol.meta.v1.ReadCatalogConfigTransferResponse;
import org.pangrova.protocol.meta.v1.ReadSourceQueryAdmissionRequest;
import org.pangrova.protocol.meta.v1.ReadSourceQueryAdmissionResponse;
import org.pangrova.protocol.meta.v1.ReadSourceCatalogAclRequest;
import org.pangrova.protocol.meta.v1.ReadSourceCatalogAclResponse;
import org.pangrova.protocol.meta.v1.SourceCatalogAclCatalog;
import org.pangrova.protocol.meta.v1.SourceCatalogAclGrant;
import org.pangrova.protocol.meta.v1.SourceCatalogAclObservation;
import org.pangrova.protocol.meta.v1.SourceCatalogAclRole;
import org.pangrova.protocol.meta.v1.SourceMetadataPrivilege;
import org.pangrova.protocol.meta.v1.ReadSourceSqlSessionRequest;
import org.pangrova.protocol.meta.v1.ReadSourceSqlSessionResponse;
import org.pangrova.protocol.meta.v1.SourceSqlSessionObservation;
import org.pangrova.protocol.meta.v1.SourceSqlSessionAssignmentReceipt;
import org.pangrova.protocol.meta.v1.SourceSqlSessionRejected;
import org.pangrova.protocol.meta.v1.SourceSqlSessionRejection;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceSqlProperty;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceQueryAdmissionObservation;
import org.pangrova.protocol.meta.v1.SourceQueryOrigin;
import org.pangrova.protocol.meta.v1.SourceQueryFrozenOutcome;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class SourceSelectedReadsTlsTest {
    @TempDir Path temporary;
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1);
    private static final String SUBJECT = "21".repeat(32);
    private static final String POLICY = "22".repeat(32);
    private static final String ACCEPTANCE = "23".repeat(32);
    private static final ProviderActor STARTER = new ProviderActor("19".repeat(32), 3);
    private static final ProviderActor VERIFIER = new ProviderActor("20".repeat(32), 4);
    private static final CatalogConfigTransferReadPurpose LIVE =
            CatalogConfigTransferReadPurpose.CATALOG_CONFIG_TRANSFER_READ_PURPOSE_LIVE_ORIGINAL_DDL;
    private static final CatalogConfigTransferReadPurpose CUSTODY =
            CatalogConfigTransferReadPurpose.CATALOG_CONFIG_TRANSFER_READ_PURPOSE_ORIGINAL_STARTED_CUSTODY;
    private static final Issuer ISSUER = new Issuer(new Owner("tenant", "writer"), "13".repeat(32), 1);
    private static final UUID SESSION = UUID.fromString("01010101-0101-0101-0101-010101010101");
    private static final FreezeQuery QUERY = new FreezeQuery(ISSUER, "create-catalog", new Session(SESSION, 0),
            "08".repeat(32), List.of(new Property(PropertyName.CATALOG, "lake")));
    private static final FreezeQuery SCHEDULED = new FreezeQuery(ISSUER, "quality", new ScheduledQuality(13, 7, 9),
            "02".repeat(32), List.of());
    private static final FreezeQuery ORDINARY = new FreezeQuery(ISSUER, "select", new Ordinary(),
            "09".repeat(32), List.of());

    /** Actual mTLS transport and original selected observation codec, not an independent real Rust root ledger. */
    @Test
    void currentActorDistinguishesDenialFromUnavailableAndMalformedResponses() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.sourceCatalogAuthority(ROUTE);
            ActorFailureAssertions.check(response -> {
                f.service.actorFailure = response;
                var deadline = Instant.now().plusSeconds(10);
                client.currentProviderActor(deadline, workflow(deadline));
            });
        }
    }

    @Test
    void currentIndependentVerifierAndLateOriginalCustodyCannotExchangeAuthority() throws Exception {
        try (var f = new Fixture()) {
            var original = original();
            Instant expired = Instant.now().minusSeconds(1);
            Instant live = Instant.now().plusSeconds(30);
            var client = f.client.sourceCatalogAuthority(ROUTE);
            var custodyWorkflow = workflow(live);
            var custody = assertInstanceOf(SourceCatalogAuthorityClient.VerifiedTransfer.class,
                    client.readTransfer(original, SUBJECT, new Start(STARTER), expired, live, CUSTODY,
                            POLICY, ACCEPTANCE, custodyWorkflow));
            assertEquals("original-version", custody.acknowledged().orElseThrow().revision().versionId());
            assertThrows(IllegalStateException.class, () -> custody.requireLiveVerification(custodyWorkflow));
            var liveWorkflow = workflow(live);
            var selected = assertInstanceOf(SourceCatalogAuthorityClient.VerifiedTransfer.class,
                    client.readTransfer(original, SUBJECT, new Start(VERIFIER), live, live, LIVE,
                            POLICY, ACCEPTANCE, liveWorkflow));
            assertEquals(STARTER, selected.originalStarter().orElseThrow());
            selected.requireLiveVerification(liveWorkflow);
            assertThrows(IllegalStateException.class, () -> selected.requireLiveVerification(workflow(live)));
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.readTransfer(original, SUBJECT, new Start(VERIFIER), expired, live,
                            CUSTODY, POLICY, ACCEPTANCE, workflow(live))).getStatus().getCode());
            f.service.mode = 1;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.readTransfer(original, SUBJECT, new Start(VERIFIER), live, live,
                            LIVE, POLICY, ACCEPTANCE, workflow(live))).getStatus().getCode());
        }
    }

    @Test
    void changedStartTargetAndPolicyDoNotProduceVerifiedTransfer() throws Exception {
        try (var f = new Fixture()) {
            Instant live = Instant.now().plusSeconds(30);
            var client = f.client.sourceCatalogAuthority(ROUTE);
            for (int mode : List.of(2, 3, 4)) {
                f.service.mode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.readTransfer(original(), SUBJECT, new Start(STARTER), live, live,
                                LIVE, POLICY, ACCEPTANCE, workflow(live))).getStatus().getCode());
            }
        }
    }

    @Test
    void genuineSelectedFreezeTimesAndReadMustBindAllOriginalQueryFields() throws Exception {
        try (var f = new Fixture()) {
            Instant live = Instant.now().plusSeconds(30);
            var client = f.client.sourceIssuerAuthority(ROUTE);
            var originalWorkflow = workflow(live);
            var frozen = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedAdmission.class,
                    client.freeze(QUERY, live, originalWorkflow));
            frozen.requireLive(originalWorkflow);
            assertThrows(IllegalArgumentException.class, () -> frozen.requireLive(workflow(live)));
            assertEquals(f.service.admitted, frozen.admission().admittedAt());
            assertEquals(f.service.expires, frozen.admission().expiresAt());
            var selected = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedAdmission.class,
                    client.readAdmission(QUERY, live, live, workflow(live)));
            assertEquals(frozen.admission(), selected.admission());
            f.service.mode = 5;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.readAdmission(QUERY, live, live, workflow(live))).getStatus().getCode());
            f.service.mode = 6;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.freeze(QUERY, live, workflow(live))).getStatus().getCode());
            f.service.mode = 7;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.freeze(QUERY, live, workflow(live))).getStatus().getCode());
            f.service.mode = 8;
            var historical = assertInstanceOf(SourceIssuerAuthorityClient.HistoricalAdmission.class,
                    client.freeze(QUERY, live, workflow(live)));
            assertEquals(f.service.admitted.minusSeconds(60), historical.admission().admittedAt());

            f.service.mode = 37;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.freeze(QUERY, live, workflow(live))).getStatus().getCode());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.readAdmission(QUERY, live, live, workflow(live))).getStatus().getCode());
        }
    }

    @Test
    void ordinaryAdmissionAndReadBindOriginalDeadlineAndCannotIssueSessionSubject() throws Exception {
        try (var f = new Fixture()) {
            var service = f.service;
            service.selectedQuery = ORDINARY;
            var client = f.client.sourceIssuerAuthority(ROUTE);
            Instant original = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(30));
            Instant status = original.plusSeconds(5);
            var workflow = workflow(original);
            var frozen = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedAdmission.class,
                    client.freeze(ORDINARY, original, workflow));
            assertEquals(original, frozen.admission().expiresAt());
            assertEquals(ORDINARY, frozen.admission().original());
            var encoded = SourceIssuerIntentCodec.freeze(ORDINARY, original);
            assertEquals(encoded.operationId(), service.lastFreeze.getOperationId());
            assertEquals(encoded.intentSha256(), service.lastFreeze.getIntentSha256());
            IntentEnvelopeAssertions.assertEnvelope(service.lastFreeze.getFreezeQuery(), encoded.discriminator(),
                    encoded.canonicalOriginalBody(), encoded.intentSha256());
            var read = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedAdmission.class,
                    client.readAdmission(ORDINARY, original, status, workflow(status)));
            assertEquals(frozen.admission(), read.admission());
            assertEquals(service.lastFreeze, service.lastRead.getOriginal());
            assertEquals(at(status), service.lastRead.getStatusDeadline());
            assertThrows(IllegalArgumentException.class, () -> client.issueSubject(ISSUER, frozen,
                    frozen.admission().admittedAt(), original, SUBJECT, original, workflow));
            assertEquals(1, service.freezeWrites);
            assertEquals(0, service.subjectWrites);
            // Even a self-consistent commitment to a different expiry must fail.
            for (int offset : List.of(-1, 1)) {
                service.sessionlessExpiryOffsetNanos = offset;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.freeze(ORDINARY, original, workflow(original))).getStatus().getCode());
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.readAdmission(ORDINARY, original, status, workflow(status)))
                        .getStatus().getCode());
            }
        }
    }

    @Test
    void scheduledQualityFreezeReadAndReplayRequireOneExactOriginalMaintenanceTerm() throws Exception {
        try (var f = new Fixture()) {
            var service = f.service;
            service.selectedQuery = SCHEDULED;
            var client = f.client.sourceIssuerAuthority(ROUTE);
            Instant original = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(30));
            Instant status = original.plusSeconds(5);
            var frozen = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedAdmission.class,
                    client.freeze(SCHEDULED, original, workflow(original)));
            assertEquals(original, frozen.admission().expiresAt());
            assertEquals(SCHEDULED, frozen.admission().original());
            var encoded = SourceIssuerIntentCodec.freeze(SCHEDULED, original);
            IntentEnvelopeAssertions.assertEnvelope(service.lastFreeze.getFreezeQuery(), encoded.discriminator(),
                    encoded.canonicalOriginalBody(), encoded.intentSha256());
            var read = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedAdmission.class,
                    client.readAdmission(SCHEDULED, original, status, workflow(status)));
            assertEquals(frozen.admission(), read.admission());
            assertEquals(service.lastFreeze, service.lastRead.getOriginal());
            assertThrows(IllegalArgumentException.class, () -> SourceIssuerIntentCodec.subjectCommitment(
                    ISSUER, read.admission(), read.admission().admittedAt(), original, SUBJECT));
            for (int offset : new int[]{-1, 1}) {
                service.sessionlessExpiryOffsetNanos = offset;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.freeze(SCHEDULED, original, workflow(original))).getStatus().getCode());
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.readAdmission(SCHEDULED, original, status, workflow(status))).getStatus().getCode());
            }
        }
    }

    @Test
    void scheduledRunCanReadOnlyItsOriginalSelectionUnderTheIssuerChannel() throws Exception {
        try (var f = new Fixture()) {
            var at = Instant.ofEpochSecond(9);
            var run = new ScheduledRun(new ScheduledQuality(13, 7, 9), 5, 6, 8, at);
            var query = new FreezeQuery(ISSUER, SourceIssuerIntentCodec.scheduledRunId("tenant", 5, at),
                    run, "02".repeat(32), List.of());
            f.service.selectedQuery = query;
            var client = f.client.sourceIssuerAuthority(ROUTE);
            Instant original = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(30));
            Instant status = original.plusSeconds(5);
            var frozen = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedAdmission.class,
                    client.freeze(query, original, workflow(original)));
            var read = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedAdmission.class,
                    client.readAdmission(query, original, status, workflow(status)));
            assertEquals(frozen.admission(), read.admission());
            assertThrows(IllegalArgumentException.class, () -> SourceIssuerIntentCodec.subjectCommitment(
                    ISSUER, read.admission(), read.admission().admittedAt(), original, SUBJECT));
            rejectChanges(f, query, List.of(
                    value -> value.setOrigin(SourceQueryOrigin.SOURCE_QUERY_ORIGIN_SCHEDULED_QUALITY),
                    value -> value.setSessionRevision(0),
                    value -> value.setMaintenanceEpoch(14),
                    value -> value.setHolderGeneration(8),
                    value -> value.setHolderToken(10),
                    value -> value.clearScheduledRun(),
                    value -> value.getScheduledRunBuilder().setRuleId(4),
                    value -> value.getScheduledRunBuilder().setRuleRevision(7),
                    value -> value.getScheduledRunBuilder().setAuthorizationRevision(9),
                    value -> value.getScheduledRunBuilder().setScheduledEpochSecond(10)));
            for (var other : List.of(SCHEDULED, ORDINARY, QUERY)) {
                rejectChanges(f, other, List.of(value -> value.getScheduledRunBuilder().setRuleId(5)));
            }
        }
    }

    @Test
    void observationsMustDeclareOneExactOriginWithoutInferringFromOptionalFields() throws Exception {
        try (var f = new Fixture()) {
            rejectChanges(f, SCHEDULED, List.of(
                    value -> value.setOrigin(SourceQueryOrigin.SOURCE_QUERY_ORIGIN_ORDINARY),
                    value -> value.setSessionId(SourceIssuerIntentCodec.sessionId(SESSION)),
                    value -> value.setSessionRevision(0),
                    value -> value.clearMaintenanceEpoch(),
                    value -> value.clearHolderGeneration(),
                    value -> value.clearHolderToken(),
                    value -> value.setMaintenanceEpoch(14),
                    value -> value.setHolderGeneration(8),
                    value -> value.setHolderToken(10)));
            rejectChanges(f, QUERY, List.of(
                    value -> value.setMaintenanceEpoch(13),
                    value -> value.setHolderGeneration(7),
                    value -> value.setHolderToken(9),
                    value -> value.clearOrigin(),
                    value -> value.setOriginValue(255),
                    value -> value.setOrigin(SourceQueryOrigin.SOURCE_QUERY_ORIGIN_ORDINARY),
                    value -> value.clearSessionId(),
                    value -> value.clearSessionRevision(),
                    value -> value.setSessionRevision(1),
                    value -> value.setSessionId(ByteString.copyFrom(new byte[16]))));
            rejectChanges(f, ORDINARY, List.of(
                    value -> value.setMaintenanceEpoch(13),
                    value -> value.setHolderGeneration(7),
                    value -> value.setHolderToken(9),
                    value -> value.clearOrigin(),
                    value -> value.setOriginValue(255),
                    value -> value.setOrigin(SourceQueryOrigin.SOURCE_QUERY_ORIGIN_SESSION),
                    value -> value.setSessionId(SourceIssuerIntentCodec.sessionId(SESSION)),
                    value -> value.setSessionRevision(0),
                    value -> value.setScopedRequestFingerprint(bytes(SourceIssuerIntentCodec.scopedRequestCommitment(
                            ISSUER.owner(), new Session(SESSION, 0), ORDINARY.rawRequestSha256()))),
                    value -> value.setEffectivePropertiesSha256(bytes(SourceIssuerIntentCodec.propertiesCommitment(
                            QUERY.effectiveProperties())))));
        }
    }

    private static void rejectChanges(Fixture fixture, FreezeQuery query,
            List<Consumer<SourceQueryAdmissionObservation.Builder>> changes) {
        var client = fixture.client.sourceIssuerAuthority(ROUTE);
        var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(30));
        fixture.service.selectedQuery = query;
        for (var alter : changes) {
            fixture.service.alterObservation = alter;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.readAdmission(query, deadline, deadline, workflow(deadline))).getStatus().getCode());
        }
    }

    @Test
    void lostSubjectResponseReadsOnlyTheSameOriginalReceiptAndNeverResends() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var live = workflow(deadline);
            var client = f.client.sourceIssuerAuthority(ROUTE);
            var selected = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedAdmission.class,
                    client.freeze(QUERY, deadline, live));
            var start = selected.admission().admittedAt();
            var expires = selected.admission().expiresAt();
            String expected = SourceIssuerIntentCodec.subjectCommitment(ISSUER, selected.admission(), start,
                    expires, SUBJECT);
            f.service.subjectExpected = expected;
            var encoded = SourceIssuerIntentCodec.subject(ISSUER, selected.admission(), start, expires,
                    SUBJECT, deadline);
            for (int mode : List.of(21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33)) {
                f.service.subjectMode = mode;
                int writes = f.service.subjectWrites, reads = f.service.subjectReads;
                if (mode == 21 || mode == 26) {
                    assertEquals(expected, assertInstanceOf(SourceIssuerAuthorityClient.SubjectCommitted.class,
                            client.issueSubject(ISSUER, selected, start, expires, SUBJECT, deadline, live)).attestationSha256());
                } else if (mode >= 27 && mode <= 29) {
                    var denied = assertInstanceOf(SourceIssuerAuthorityClient.Rejected.class,
                            client.issueSubject(ISSUER, selected, start, expires, SUBJECT, deadline, live));
                    assertEquals(mode == 28 ? SourceAuthorityUnavailable.Reason.PERMISSION_DENIED
                            : SourceAuthorityUnavailable.Reason.UNAVAILABLE, denied.reason());
                } else {
                    var failure = assertThrows(StatusRuntimeException.class,
                            () -> client.issueSubject(ISSUER, selected, start, expires, SUBJECT, deadline, live));
                    assertEquals(mode == 22 ? Status.Code.UNAVAILABLE : mode == 25 ? Status.Code.PERMISSION_DENIED
                            : Status.Code.DATA_LOSS, failure.getStatus().getCode());
                }
                assertEquals(writes + 1, f.service.subjectWrites);
                assertEquals(encoded.intentSha256(), f.service.lastSubject.getIntentSha256());
                IntentEnvelopeAssertions.assertEnvelope(f.service.lastSubject.getSubject(), 24,
                        encoded.canonicalOriginalBody(), encoded.intentSha256());
                assertEquals(reads + (mode == 25 || mode == 28 ? 0 : 1), f.service.subjectReads);
            }
        }
    }

    @Test
    void selectedRoleAndWorkflowAreNotInterchangeable() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var provider = f.client.sourceCatalogAuthority(ROUTE);
            var issuer = f.client.sourceIssuerAuthority(ROUTE);
            var live = workflow(deadline);
            var actor = provider.currentProviderActor(deadline, live);
            assertEquals(new ProviderActor(f.service.selfCertificate, 2), provider.requireProviderActor(actor, live));
            assertThrows(StatusRuntimeException.class,
                    () -> issuer.requireIssuerActor(ISSUER.owner(), actor, live));
            assertThrows(StatusRuntimeException.class,
                    () -> provider.requireProviderActor(actor, workflow(deadline)));
            var issuerProof = issuer.currentIssuerActor(deadline, live);
            assertEquals(new Issuer(ISSUER.owner(), f.service.selfCertificate, 2),
                    issuer.requireIssuerActor(ISSUER.owner(), issuerProof, live));
            assertThrows(StatusRuntimeException.class, () -> provider.requireProviderActor(issuerProof, live));
        }
    }

    @Test
    void stalledWallCannotExtendCurrentActorProofBeyondMonotonicInterval() {
        Instant observed = Instant.ofEpochSecond(100);
        var expiry = ReadObservationChecks.ProofExpiry.from(10, observed, observed.plusSeconds(4),
                observed, Duration.ofSeconds(60).toNanos());
        assertTrue(expiry.live(observed, 10 + Duration.ofSeconds(3).toNanos()));
        assertFalse(expiry.live(observed, 10 + Duration.ofSeconds(4).toNanos()));
        assertFalse(expiry.live(observed.plusSeconds(4), 10));
        assertFalse(expiry.live(observed.minusNanos(1), 10));
        assertFalse(expiry.live(observed, 9));
        assertEquals(Duration.ofSeconds(1).toNanos(),
                expiry.remainingNanos(observed.plusSeconds(3), 10 + Duration.ofSeconds(1).toNanos()));
        var narrower = ReadObservationChecks.ProofExpiry.from(10, observed, observed.plusSeconds(4), observed, 30);
        assertEquals(1, narrower.remainingNanos(observed, 39));
        assertEquals(0, narrower.remainingNanos(observed, 40));
    }

    @Test
    void shortProofMayEndExactlyAtFiveSecondsAndAtTheRequestDeadline() {
        Instant observed = Instant.now();
        Instant end = observed.plusSeconds(5);
        assertEquals(end, ReadObservationChecks.requireExpiry(observed, at(end), end, "invalid"));
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> ReadObservationChecks.requireExpiry(observed, at(end.plusNanos(1)), end.plusSeconds(1), "cut"))
                .getStatus().getCode());
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> ReadObservationChecks.requireExpiry(observed, at(end), end.minusNanos(1), "invalid"))
                .getStatus().getCode());
    }

    @Test
    void malformedCurrentActorObservationCannotMintAProof() throws Exception {
        try (var f = new Fixture()) {
            for (int mode : List.of(9, 10, 11, 12, 13, 14, 15, 34, 35)) {
                f.service.mode = mode;
                Instant deadline = Instant.now().plusSeconds(30);
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> f.client.sourceCatalogAuthority(ROUTE).currentProviderActor(deadline, workflow(deadline)))
                        .getStatus().getCode(), "mode " + mode);
            }
        }
    }

    @Test
    void committedSessionExpiryIsARecordedTimeAndMustBeRepresentable() throws Exception {
        try (var f = new Fixture()) {
            var issuer = f.client.sourceIssuerAuthority(ROUTE);
            Instant deadline = Instant.now().plusSeconds(30);
            var open = new SourceIssuerIntentCodec.OpenSession(SESSION, "02".repeat(32), List.of(), 60_000);
            var committed = assertInstanceOf(SourceIssuerAuthorityClient.SessionCommitted.class,
                    issuer.mutateSession(ISSUER, open, deadline, workflow(deadline)));
            assertEquals(f.service.expires, committed.expiresAt());
            f.service.mode = 38;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> issuer.mutateSession(ISSUER, open, deadline, workflow(deadline))).getStatus().getCode());
        }
    }

    @Test
    void exactCurrentSessionAndRetainedOriginalAssignmentHaveDistinctPurpose() throws Exception {
        try (var f = new Fixture()) {
            var issuer = f.client.sourceIssuerAuthority(ROUTE);
            Instant deadline = Instant.now().plusSeconds(30);
            var live = workflow(deadline);
            var actor = issuer.currentIssuerActor(deadline, live);
            var head = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedSessionRead.class,
                    issuer.readActiveHead(ISSUER.owner(), SESSION, actor, deadline, live));
            head.requireActiveHead(live);
            assertEquals(2, head.revision());
            assertEquals(SESSION, head.session());
            assertTrue(Instant.now().isBefore(head.expiresAt()));
            var prior = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedSessionRead.class,
                    issuer.readAssignmentReceipt(ISSUER.owner(), SESSION, "original-query", actor, deadline, live));
            prior.requireAssignmentReceipt(live);
            assertEquals(new Property(PropertyName.CATALOG, "lake"), prior.assignedProperty(live));
            assertThrows(StatusRuntimeException.class, () -> head.assignedProperty(live));
            assertThrows(StatusRuntimeException.class, () -> prior.requireActiveHead(live));
            assertThrows(StatusRuntimeException.class, () -> head.requireAssignmentReceipt(live));
            assertEquals(1, prior.revision());
            assertTrue(Instant.now().isAfter(prior.expiresAt()));
            assertThrows(StatusRuntimeException.class, () -> prior.requireAssignmentReceipt(workflow(deadline)));
        }
    }

    @Test
    void malformedSessionReadAndForeignIssuePurposeNeverBecomePositive() throws Exception {
        try (var f = new Fixture()) {
            var issuer = f.client.sourceIssuerAuthority(ROUTE);
            for (int mode = 16; mode <= 23; mode++) {
                f.service.mode = mode;
                Instant deadline = Instant.now().plusSeconds(30);
                var live = workflow(deadline);
                var actor = issuer.currentIssuerActor(deadline, live);
                assertThrows(StatusRuntimeException.class, () -> issuer.readAssignmentReceipt(
                        ISSUER.owner(), SESSION, "original-query", actor, deadline, live));
            }
        }
    }

    @Test
    void assignmentPropertyMustBePresentOnlyOnItsOwnRevision() throws Exception {
        try (var f = new Fixture()) {
            var issuer = f.client.sourceIssuerAuthority(ROUTE);
            Instant deadline = Instant.now().plusSeconds(30);
            var live = workflow(deadline);
            var actor = issuer.currentIssuerActor(deadline, live);
            for (int mode : List.of(55, 56, 57)) {
                f.service.mode = mode;
                var malformed = assertThrows(StatusRuntimeException.class, () -> issuer.readAssignmentReceipt(
                        ISSUER.owner(), SESSION, "original-query", actor, deadline, live));
                assertEquals(Status.Code.DATA_LOSS, malformed.getStatus().getCode());
            }
            f.service.mode = 58;
            assertThrows(StatusRuntimeException.class, () -> issuer.readActiveHead(
                    ISSUER.owner(), SESSION, actor, deadline, live));
            assertThrows(StatusRuntimeException.class, () -> issuer.readOpenReceipt(
                    ISSUER.owner(), "04".repeat(32), 1000, List.of(new Property(PropertyName.CATALOG, "lake")),
                    actor, deadline, live));
        }
    }

    @Test
    void selectedReadCutCannotOutliveOriginalHeadOrReplayHorizon() throws Exception {
        try (var f = new Fixture()) {
            var issuer = f.client.sourceIssuerAuthority(ROUTE);
            Instant deadline = Instant.now().plusSeconds(30);
            var live = workflow(deadline);
            var actor = issuer.currentIssuerActor(deadline, live);
            f.service.mode = 24;
            assertThrows(StatusRuntimeException.class, () -> issuer.readActiveHead(
                    ISSUER.owner(), SESSION, actor, deadline, live));
            f.service.mode = 25;
            assertThrows(StatusRuntimeException.class, () -> issuer.readAssignmentReceipt(
                    ISSUER.owner(), SESSION, "original-query", actor, deadline, live));
            f.service.mode = 26;
            var head = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedSessionRead.class,
                    issuer.readActiveHead(ISSUER.owner(), SESSION, actor, deadline, live));
            head.requireActiveHead(live);
            f.service.mode = 27;
            var receipt = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedSessionRead.class,
                    issuer.readAssignmentReceipt(ISSUER.owner(), SESSION, "original-query", actor, deadline, live));
            receipt.requireAssignmentReceipt(live);
            f.service.mode = 36;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> issuer.readAssignmentReceipt(ISSUER.owner(), SESSION, "original-query", actor,
                            deadline, live)).getStatus().getCode());
        }
    }

    @Test
    void keyedOpenExactOriginalServerReceiptAndExplicitKnownConditions() throws Exception {
        try (var f = new Fixture()) {
            var issuer = f.client.sourceIssuerAuthority(ROUTE);
            Instant deadline = Instant.now().plusSeconds(30);
            var live = workflow(deadline);
            var actor = issuer.currentIssuerActor(deadline, live);
            var props = List.of(new Property(PropertyName.CATALOG, "lake"));
            var opened = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedSessionRead.class,
                    issuer.readOpenReceipt(ISSUER.owner(), "04".repeat(32), 1000, props, actor, deadline, live));
            opened.requireOpenReceipt(live);
            assertEquals(SESSION, opened.session());
            assertEquals(0, opened.revision());
            assertThrows(StatusRuntimeException.class, () -> opened.requireAssignmentReceipt(live));
            assertThrows(StatusRuntimeException.class, () -> opened.requireActiveHead(live));
            f.service.mode = 28;
            var conflict = assertInstanceOf(SourceIssuerAuthorityClient.SessionConditionRejected.class,
                    issuer.readOpenReceipt(ISSUER.owner(), "04".repeat(32), 1000, props, actor, deadline, live));
            assertEquals(SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_OPEN_CONFLICT, conflict.reason());
            f.service.mode = 29;
            var expired = assertInstanceOf(SourceIssuerAuthorityClient.SessionConditionRejected.class,
                    issuer.readOpenReceipt(ISSUER.owner(), "04".repeat(32), 1000, props, actor, deadline, live));
            assertEquals(SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_RECEIPT_EXPIRED, expired.reason());
            f.service.mode = 30;
            assertInstanceOf(SourceIssuerAuthorityClient.Rejected.class,
                    issuer.readOpenReceipt(ISSUER.owner(), "04".repeat(32), 1000, props, actor, deadline, live));
            for (int mode = 31; mode <= 33; mode++) {
                f.service.mode = mode;
                assertThrows(StatusRuntimeException.class, () -> issuer.readOpenReceipt(
                        ISSUER.owner(), "04".repeat(32), 1000, props, actor, deadline, live));
            }
        }
    }

    @Test
    void exactCatalogAclReadVerifiesCutGrantsAndFailsClosedOnUnavailableOrTampered() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var client = f.client.sourceCatalogAuthority(ROUTE);
            var check = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT,
                    "lake", "raw", "events");
            var verified = assertInstanceOf(SourceCatalogAuthorityClient.VerifiedCatalogAcl.class,
                    client.readCatalogAcl("tenant-a", "alice", Optional.of(check), OptionalLong.of(2),
                            deadline, workflow(deadline)));
            var observation = verified.observation();
            assertEquals("tenant-a", observation.tenant());
            assertEquals("alice", observation.principal());
            assertEquals(2, observation.authorizationRevision());
            assertEquals(8, observation.appliedRevision());
            assertTrue(observation.canSelectTable("lake", "raw", "events"));
            assertFalse(observation.canAccessCatalog("lake"),
                    "table SELECT grant never satisfies catalog SELECT");
            assertFalse(observation.visibleCatalogNames().contains("lake"));
            assertTrue(observation.catalogVisibleToTenant("lake"));
            assertEquals(2, f.service.lastCatalogAcl.getExpectedAuthorizationRevision());
            assertTrue(observation.checked() && observation.authorized());

            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.readCatalogAcl("tenant-a", "alice", Optional.of(check), OptionalLong.of(3),
                            deadline, workflow(deadline))).getStatus().getCode());
            assertEquals(3, f.service.lastCatalogAcl.getExpectedAuthorizationRevision());

            // Full effective ACL view without a single target check.
            var view = assertInstanceOf(SourceCatalogAuthorityClient.VerifiedCatalogAcl.class,
                    client.readCatalogAcl("tenant-a", "alice", Optional.empty(), OptionalLong.empty(),
                            deadline, workflow(deadline)));
            assertFalse(view.observation().checked());
            assertFalse(view.observation().authorized());

            f.service.mode = 40;
            var denied = assertInstanceOf(SourceCatalogAuthorityClient.Unavailable.class,
                    client.readCatalogAcl("tenant-a", "alice", Optional.empty(), OptionalLong.empty(),
                            deadline, workflow(deadline)));
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED, denied.reason());
            f.service.mode = 41;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> client.readCatalogAcl("tenant-a", "alice", Optional.empty(),
                            OptionalLong.empty(), deadline, workflow(deadline))).getStatus().getCode());
            for (int mode : List.of(42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54)) {
                f.service.mode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.readCatalogAcl("tenant-a", "alice", Optional.of(check),
                                OptionalLong.of(2), deadline, workflow(deadline))).getStatus().getCode(),
                        "mode " + mode);
            }
        }
    }

    @Test
    void principalCatalogAclSelectsOneCutWithoutClaimOrFilePrivileges() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var client = f.client.sourceCatalogAuthority(ROUTE);
            var verified = assertInstanceOf(SourceCatalogAuthorityClient.VerifiedCatalogAcl.class,
                    client.readPrincipalCatalogAcl("alice", Optional.empty(), deadline, workflow(deadline)));
            verified.requireLive();
            assertEquals("alice", verified.observation().principal());
            assertEquals("tenant-a", verified.observation().tenant());
            assertTrue(verified.observation().canSelectTable("lake", "raw", "events"));
            assertFalse(verified.observation().canAccessCatalog("lake"));
            var request = f.service.lastCatalogAcl;
            assertTrue(request.getResolveTenantFromPrincipal());
            assertTrue(request.getTenant().isEmpty());
            assertTrue(request.getCatalog().isEmpty());
            assertFalse(request.getMembershipOnly());
            assertFalse(request.hasFileCheck());
            assertFalse(verified.observation().checked());
            for (int mode : List.of(44, 46, 49, 55, 56, 57)) {
                f.service.mode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.readPrincipalCatalogAcl("alice", Optional.empty(), deadline, workflow(deadline)))
                        .getStatus().getCode(), "mode " + mode);
            }
            f.service.mode = 40;
            var denied = assertInstanceOf(SourceCatalogAuthorityClient.Unavailable.class,
                    client.readPrincipalCatalogAcl("alice", Optional.empty(), deadline, workflow(deadline)));
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED, denied.reason());
            f.service.mode = 41;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> client.readPrincipalCatalogAcl("alice", Optional.empty(), deadline, workflow(deadline)))
                    .getStatus().getCode());
        }
    }

    @Test
    void exactFileAclReadResolvesPrincipalTenantAndValidatesFileGrants() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(30);
            var client = f.client.sourceCatalogAuthority(ROUTE);
            var check = SourceCatalogAclView.FileCheck.stage("READ_STAGE", "lake", "raw", "events");
            var verified = assertInstanceOf(SourceCatalogAuthorityClient.VerifiedCatalogAcl.class,
                    client.readFileAcl(Optional.empty(), "alice", Optional.of(check), OptionalLong.of(2),
                            deadline, workflow(deadline)));
            var observation = verified.observation();
            assertEquals("tenant-a", observation.tenant());
            assertEquals("alice", observation.principal());
            assertTrue(f.service.lastCatalogAcl.getResolveTenantFromPrincipal());
            assertTrue(f.service.lastCatalogAcl.getTenant().isEmpty());
            assertTrue(f.service.lastCatalogAcl.hasFileCheck());
            assertEquals("READ_STAGE", f.service.lastCatalogAcl.getFileCheck().getPrivilege());
            assertTrue(observation.checked() && observation.authorized());
            assertTrue(observation.authorizedFile(check));
            assertFalse(observation.authorizedFile(
                    SourceCatalogAclView.FileCheck.stage("WRITE_STAGE", "lake", "raw", "events")));

            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.readFileAcl(Optional.empty(), "alice", Optional.of(check), OptionalLong.of(1),
                            deadline, workflow(deadline))).getStatus().getCode());
            assertEquals(1, f.service.lastCatalogAcl.getExpectedAuthorizationRevision());

            var explicit = assertInstanceOf(SourceCatalogAuthorityClient.VerifiedCatalogAcl.class,
                    client.readFileAcl(Optional.of("tenant-a"), "alice", Optional.of(check),
                            OptionalLong.empty(), deadline, workflow(deadline)));
            assertEquals("tenant-a", explicit.observation().tenant());
            assertFalse(f.service.lastCatalogAcl.getResolveTenantFromPrincipal());
            assertEquals("tenant-a", f.service.lastCatalogAcl.getTenant());

            var view = assertInstanceOf(SourceCatalogAuthorityClient.VerifiedCatalogAcl.class,
                    client.readFileAcl(Optional.empty(), "alice", Optional.empty(), OptionalLong.empty(),
                            deadline, workflow(deadline)));
            assertFalse(view.observation().checked());
            assertFalse(view.observation().authorized());
            assertTrue(view.observation().authorizedFile(check));

            f.service.mode = 53;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.readFileAcl(Optional.empty(), "alice", Optional.of(check),
                            OptionalLong.empty(), deadline, workflow(deadline))).getStatus().getCode());
            f.service.mode = 40;
            var denied = assertInstanceOf(SourceCatalogAuthorityClient.Unavailable.class,
                    client.readFileAcl(Optional.empty(), "alice", Optional.of(check),
                            OptionalLong.empty(), deadline, workflow(deadline)));
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED, denied.reason());
            f.service.mode = 41;
            assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
                    () -> client.readFileAcl(Optional.empty(), "alice", Optional.of(check),
                            OptionalLong.empty(), deadline, workflow(deadline))).getStatus().getCode());
        }
    }

    private static final class FixtureService extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        volatile int mode;
        volatile int subjectMode, subjectWrites, subjectReads;
        volatile String subjectExpected;
        volatile SourceAuthorityMutationRequest lastSubject, lastFreeze;
        volatile FreezeQuery selectedQuery = QUERY;
        volatile ReadSourceQueryAdmissionRequest lastRead;
        volatile int freezeWrites, sessionlessExpiryOffsetNanos;
        volatile Consumer<SourceQueryAdmissionObservation.Builder> alterObservation = value -> {};
        volatile ReadSourceCatalogAclRequest lastCatalogAcl;

        @Override
        public void readSourceCatalogAcl(ReadSourceCatalogAclRequest request,
                StreamObserver<ReadSourceCatalogAclResponse> out) {
            lastCatalogAcl = request;
            if (mode == 40) {
                out.onNext(ReadSourceCatalogAclResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED)).build());
                out.onCompleted();
                return;
            }
            if (mode == 41) {
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            Instant now = Instant.now().minusMillis(10);
            boolean checked = request.getPrivilege() != SourceMetadataPrivilege.SOURCE_METADATA_PRIVILEGE_UNSPECIFIED
                    || request.hasFileCheck();
            var grant = SourceCatalogAclGrant.newBuilder().setId(11).setPrivilege("SELECT").setObjectType("TABLE")
                    .setCatalog("lake").setSchema("raw").setTable("events").setGrantedAt(at(now));
            var fileGrant = SourceCatalogAclGrant.newBuilder().setId(12).setPrivilege("READ_STAGE")
                    .setObjectType("STAGE").setCatalog("lake").setSchema("raw").setTable("events")
                    .setGrantedAt(at(now));
            if (mode == 54) grant.setGrantedAt(at(now).toBuilder().setEpochSecond(Long.MAX_VALUE));
            if (mode == 47) {
                var duplicate = grant.clone();
                var role = SourceCatalogAclRole.newBuilder().setRole("reader")
                        .addGrants(grant).addGrants(duplicate.setPrivilege("SHOW_COLUMNS"));
                var observation = catalogAclObservation(request, now, checked, "reader", List.of(role.build()));
                out.onNext(ReadSourceCatalogAclResponse.newBuilder().setObservation(observation.build()).build());
                out.onCompleted();
                return;
            }
            var role = SourceCatalogAclRole.newBuilder().setRole("reader").addGrants(grant)
                    .addGrants(fileGrant);
            var roleList = List.of(role.build());
            var observation = catalogAclObservation(request, now, checked,
                    mode == 48 ? "other" : "reader", roleList);
            if (mode == 42) observation.setTenant("foreign");
            if (mode == 43) observation.setRoute(request.getRoute().toBuilder()
                    .setClusterIncarnation(ByteString.copyFromUtf8("foreign")));
            if (mode == 44) observation.setObservationExpiresAt(at(now.minusSeconds(1)));
            if (mode == 45) observation.setObservationExpiresAt(at(now.plusSeconds(6)));
            if (mode == 46) observation.setAuthorizationRevision(0);
            if (mode == 49) observation.setTenantActive(false);
            if (mode == 55) observation.clearTenant();
            if (mode == 56) observation.setPrincipal("foreign");
            if (mode == 57) observation.setChecked(true);
            if (mode == 50) observation.setChecked(false);
            if (mode == 51) {
                observation.setAuthorized(true).clearRoleGrants().addRoleGrants(
                        SourceCatalogAclRole.newBuilder().setRole("reader")
                                .addGrants(grant.setTable("other")));
            }
            if (mode == 52) observation.clearCatalogs();
            if (mode == 53) observation.setObservationExpiresAt(at(now).toBuilder().setEpochSecond(Long.MAX_VALUE));
            out.onNext(ReadSourceCatalogAclResponse.newBuilder().setObservation(observation.build()).build());
            out.onCompleted();
        }

        private SourceCatalogAclObservation.Builder catalogAclObservation(ReadSourceCatalogAclRequest request,
                Instant now, boolean checked, String roleName, List<SourceCatalogAclRole> roles) {
            boolean authorized;
            if (request.hasFileCheck()) {
                var file = request.getFileCheck();
                authorized = checked && file.getPrivilege().equals("READ_STAGE")
                        && file.getObject().getNumber() == 2 && file.getCatalog().equals("lake")
                        && file.getSchema().equals("raw") && file.getName().equals("events");
            } else {
                authorized = checked && request.getCatalog().equals("lake")
                        && request.getSchema().equals("raw") && request.getTable().equals("events");
            }
            String tenant = request.getResolveTenantFromPrincipal() ? "tenant-a" : request.getTenant();
            return SourceCatalogAclObservation.newBuilder().setRoute(request.getRoute()).setApplied(log())
                    .setObservedAt(at(now)).setObservationExpiresAt(at(now.plusSeconds(4)))
                    .setAuthorizationRevision(2).setTenant(tenant)
                    .setPrincipal(request.getPrincipal()).setTenantActive(true)
                    .addAllowedCatalogs("lake").addAllowedSchemas("raw")
                    .setMembershipRole("member").addDirectRoles(roleName)
                    .addAllRoleGrants(roles)
                    .addCatalogs(SourceCatalogAclCatalog.newBuilder().setCatalogName("lake")
                            .setCatalogIncarnation("inc").setDescriptorRevision(7)
                            .setDescriptorSha256(bytes("aa".repeat(32))).setProvider("lance")
                            .setCatalogType("CONNECTOR").setCatalogState("ACTIVE")
                            .setDeploymentUse("SERVING").addAllowedTenants("tenant-a"))
                    .setChecked(checked).setAuthorized(authorized);
        }
        @Override
        public void resolveSourceAuthority(org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest request,
                StreamObserver<org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse> out) {
            subjectReads++;
            var original = request.getOriginal();
            if (!original.equals(lastSubject) || !request.getStatusDeadline().equals(original.getAbsoluteDeadline())) {
                out.onError(Status.INVALID_ARGUMENT.asRuntimeException()); return;
            }
            var status = org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse.newBuilder();
            if (subjectMode == 32) {
                status.setUnavailable(SourceAuthorityUnavailable.getDefaultInstance());
            } else if (subjectMode == 33) {
                out.onNext(status.build());
                out.onCompleted();
                return;
            } else if (subjectMode == 29) {
                status.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED));
            } else if (subjectMode == 22 || subjectMode == 27 || subjectMode == 30 || subjectMode == 31) {
                var missing = org.pangrova.protocol.meta.v1.SourceAuthorityMissing.newBuilder()
                        .setOperationId(original.getOperationId()).setIntentSha256(original.getIntentSha256());
                if (subjectMode != 30) missing.setApplied(log()).setObservedAt(at(Instant.now()));
                if (subjectMode == 31) missing.setIntentSha256(bytes(POLICY));
                status.setMissing(missing);
            } else {
                status.setReceipt(SourceAuthorityMutationReceipt.newBuilder().setOperationId(original.getOperationId())
                        .setIntentSha256(subjectMode == 23 ? bytes(POLICY) : original.getIntentSha256())
                        .setOriginalDeadline(original.getAbsoluteDeadline()).setAppliedRevision(8)
                        .setSubjectAttested(org.pangrova.protocol.meta.v1.SourceSubjectAttestedOutcome.newBuilder()
                                .setAttestationSha256(bytes(subjectMode == 24 ? POLICY : subjectExpected))));
            }
            out.onNext(status.build()); out.onCompleted();
        }
        String selfCertificate;

        private volatile ReadCurrentSourceActorResponse actorFailure;

        @Override
        public void readCurrentSourceActor(ReadCurrentSourceActorRequest request,
                StreamObserver<ReadCurrentSourceActorResponse> out) {
            if (actorFailure != null) {
                out.onNext(actorFailure);
                out.onCompleted();
                return;
            }
            Instant now = Instant.now().minusMillis(10);
            var route = request.getRoute();
            var root = route.toBuilder().setScopeId(ByteString.copyFromUtf8("system/root-directory/v1"));
            if (mode == 10) root.setGroupId(ByteString.copyFromUtf8("foreign"));
            var builder = CurrentSourceActorObservation.newBuilder().setRoute(route).setRootRoute(root)
                    .setRegistryRoute(mode == 11 ? route.toBuilder().setAuthorityEpoch(99).build() : route)
                    .setApplied(log()).setObservedAt(at(mode == 12 ? now.plusSeconds(10) : now))
                    .setExpiresAt(at(mode == 13 ? now.plusSeconds(6) : mode == 14 ? now : now.plusSeconds(4)))
                    .setRole(mode == 9 ? RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_WORKER : request.getExpectedRole())
                    .setCertificateSha256(bytes(selfCertificate)).setEnrollmentRevision(mode == 15 ? 9 : 2)
                    .setEnrollmentSha256(bytes("a1".repeat(32))).setPermanentProcessSha256(bytes("a2".repeat(32)));
            if (mode == 34) builder.setExpiresAt(at(now).toBuilder().setNano(1_000_000_000));
            if (mode == 35) builder.setExpiresAt(at(now).toBuilder().setEpochSecond(Long.MAX_VALUE));
            out.onNext(ReadCurrentSourceActorResponse.newBuilder().setObservation(builder).build());
            out.onCompleted();
        }

        final Instant admitted = Instant.now().minusSeconds(1);
        final Instant expires = admitted.plusSeconds(60);
        private Instant admissionExpiry(SourceAuthorityMutationRequest original) {
            return !(selectedQuery.origin() instanceof Session)
                    ? MetaWireCodec.decodeInstant(original.getAbsoluteDeadline()).plusNanos(sessionlessExpiryOffsetNanos)
                    : expires;
        }

        @Override
        public void readSourceSqlSession(ReadSourceSqlSessionRequest request,
                StreamObserver<ReadSourceSqlSessionResponse> out) {
            if (request.hasOpenReceipt() && mode >= 28 && mode <= 30) {
                var response = ReadSourceSqlSessionResponse.newBuilder();
                if (mode == 30) {
                    response.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                            .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE));
                } else {
                    response.setRejected(SourceSqlSessionRejected.newBuilder().setReason(mode == 28
                            ? SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_OPEN_CONFLICT
                            : SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_RECEIPT_EXPIRED));
                }
                out.onNext(response.build());
                out.onCompleted();
                return;
            }
            Instant now = Instant.now().minusMillis(10);
            var builder = SourceSqlSessionObservation.newBuilder().setRoute(request.getRoute()).setApplied(log())
                    .setObservedAt(at(now)).setObservationExpiresAt(at(mode == 22 ? now : now.plusSeconds(4)))
                    .setTenant(mode == 16 ? "foreign" : request.getTenant()).setPrincipal(request.getPrincipal())
                    .setSessionId(mode == 17 ? ByteString.copyFrom(new byte[16]) : request.getSessionId())
                    .setRevision(mode == 18 ? 0 : request.hasActiveHead() ? 2 : 1).setRowRevision(mode == 19 ? 9 : 7)
                    .setExpiresAt(at(request.hasActiveHead() ? now.plusSeconds(60) : now.minusSeconds(1)))
                    .addProperties(SourceSqlProperty.newBuilder().setCatalog("lake"));
            if (mode == 36) builder.setExpiresAt(at(Instant.MAX));
            if (mode == 20) builder.addProperties(SourceSqlProperty.newBuilder().setCatalog("duplicate"));
            if (mode == 23) builder.setPrincipal("foreign");
            if (mode == 24 || mode == 26) builder.setExpiresAt(at(now.plusSeconds(2)));
            if (mode == 25 || mode == 27) builder.setExpiresAt(at(now.minus(Duration.ofDays(7)).plusSeconds(2)));
            if (mode == 26 || mode == 27) builder.setObservationExpiresAt(at(now.plusSeconds(2)));
            if (request.hasActiveHead()) builder.setActiveHead(request.getActiveHead());
            else if (request.hasOpenReceipt()) {
                if (!request.getSessionId().isEmpty()) throw new IllegalArgumentException("caller Open UUID");
                builder.setSessionId(ByteString.copyFrom(ByteBuffer.allocate(16).putLong(SESSION.getMostSignificantBits())
                        .putLong(SESSION.getLeastSignificantBits()).array())).setRevision(mode == 32 ? 1 : 0);
                builder.setOpenReceipt(mode == 31 ? request.getOpenReceipt().toBuilder().setOriginalLifetimeMs(2000).build()
                        : request.getOpenReceipt());
                if (mode == 33) builder.clearProperties().addProperties(SourceSqlProperty.newBuilder().setCatalog("wrong"));
            } else {
                builder.setAssignmentReceipt(mode == 21
                        ? SourceSqlSessionAssignmentReceipt.newBuilder()
                                .setOriginalOperationId(ByteString.copyFromUtf8("other-query")).build()
                        : request.getAssignmentReceipt());
                if (mode != 55) builder.setAssignedProperty(SourceSqlProperty.newBuilder()
                        .setCatalog(mode == 56 ? "other" : "lake"));
                if (mode == 57) builder.setAssignedProperty(SourceSqlProperty.getDefaultInstance());
            }
            if (mode == 58) builder.setAssignedProperty(SourceSqlProperty.newBuilder().setCatalog("lake"));
            out.onNext(ReadSourceSqlSessionResponse.newBuilder().setObservation(builder).build());
            out.onCompleted();
        }

        @Override
        public void readCatalogConfigTransfer(ReadCatalogConfigTransferRequest request,
                StreamObserver<ReadCatalogConfigTransferResponse> out) {
            try {
                var original = original();
                var target = original.draft().target();
                var observation = CatalogConfigTransferObservation.newBuilder()
                        .setRoute(request.getOriginal().getRoute()).setApplied(log()).setObservedAt(at(Instant.now()))
                        .setCellRevision(7).setPurpose(request.getPurpose()).setPhase(mode == 1 ? 2 : 3)
                        .setTransferSha256(bytes("24".repeat(32)))
                        .setCanonicalImmutableTarget(ByteString.copyFrom(target.canonicalBytes(4 * 1024 * 1024)))
                        .setOriginalStartSha256(bytes(mode == 2 ? "25".repeat(32)
                                : SourceCatalogIntentCodec.startSha256(original, STARTER)))
                        .setOriginalStartCertificateSha256(bytes(STARTER.certificate()))
                        .setOriginalStartEnrollmentRevision(STARTER.enrollmentRevision())
                        .setProviderPolicySha256(bytes(mode == 4 ? "26".repeat(32) : POLICY))
                        .setProviderAcceptanceSha256(bytes(ACCEPTANCE));
                if (mode != 1) {
                    var ref = new TransferObject(target.target().acknowledged("original-version"),
                            mode == 3 ? "27".repeat(32) : target.contentSha256());
                    try (var buffer = new ByteArrayOutputStream(); var output = new DataOutputStream(buffer)) {
                        ref.encodeTo(output);
                        observation.setCanonicalAcknowledgedRef(ByteString.copyFrom(buffer.toByteArray()));
                    }
                }
                out.onNext(ReadCatalogConfigTransferResponse.newBuilder().setObservation(observation).build());
                out.onCompleted();
            } catch (Exception e) {
                out.onError(Status.INTERNAL.withCause(e).asRuntimeException());
            }
        }

        @Override
        public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            if (subjectMode >= 21 && subjectMode <= 33) {
                subjectWrites++;
                lastSubject = request;
                if (subjectMode >= 26) {
                    var failure = SourceAuthorityUnavailable.newBuilder().setReason(subjectMode == 28
                            ? SourceAuthorityUnavailable.Reason.PERMISSION_DENIED : SourceAuthorityUnavailable.Reason.UNAVAILABLE);
                    out.onNext(SourceAuthorityMutationResponse.newBuilder().setUnavailable(failure).build());
                    out.onCompleted();
                    return;
                }
                out.onError((subjectMode == 25 ? Status.PERMISSION_DENIED : Status.UNAVAILABLE).asRuntimeException());
                return;
            }
            if (request.hasSession()) {
                var receipt = SourceAuthorityMutationReceipt.newBuilder().setOperationId(request.getOperationId())
                        .setIntentSha256(request.getIntentSha256()).setOriginalDeadline(request.getAbsoluteDeadline())
                        .setAppliedRevision(7);
                var session = receipt.getSqlSessionBuilder().setSessionId(SourceIssuerIntentCodec.sessionId(SESSION))
                        .setRevision(0).setClosed(false).setExpiresAt(at(expires));
                if (mode == 38) session.setExpiresAt(at(expires).toBuilder().setEpochSecond(Long.MAX_VALUE));
                out.onNext(SourceAuthorityMutationResponse.newBuilder().setReceipt(receipt).build());
                out.onCompleted();
                return;
            }
            lastFreeze = request;
            freezeWrites++;
            Instant start = mode == 6 ? admitted.minusSeconds(1) : mode == 7 ? admitted.plusSeconds(30)
                    : mode == 8 ? admitted.minusSeconds(60) : admitted;
            Instant end = mode == 8 ? admitted.minusSeconds(30) : admissionExpiry(request);
            String sha = SourceIssuerIntentCodec.admissionCommitment(selectedQuery,
                    mode == 6 ? admitted : start, end);
            var receipt = SourceAuthorityMutationReceipt.newBuilder().setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256()).setOriginalDeadline(request.getAbsoluteDeadline())
                    .setAppliedRevision(7).setQueryFrozen(SourceQueryFrozenOutcome.newBuilder()
                            .setAdmissionSha256(bytes(sha)).setAdmittedAt(at(start)).setExpiresAt(at(end)));
            if (mode == 37) receipt.getQueryFrozenBuilder().setAdmittedAt(at(start).toBuilder()
                    .setEpochSecond(Long.MAX_VALUE));
            out.onNext(SourceAuthorityMutationResponse.newBuilder().setReceipt(receipt).build());
            out.onCompleted();
        }

        @Override
        public void readSourceQueryAdmission(ReadSourceQueryAdmissionRequest request,
                StreamObserver<ReadSourceQueryAdmissionResponse> out) {
            lastRead = request;
            var original = request.getOriginal();
            var query = selectedQuery;
            var expiry = admissionExpiry(original);
            var value = SourceQueryAdmissionObservation.newBuilder().setRoute(original.getRoute()).setApplied(log())
                    .setCellRevision(7).setObservedAt(at(Instant.now())).setTenant(ISSUER.owner().tenant())
                    .setPrincipal(ISSUER.owner().principal())
                    .setQueryOperationId(ByteString.copyFromUtf8(query.query()))
                    .setAdmittedAt(at(admitted)).setExpiresAt(at(expiry))
                    .setRawRequestFingerprint(bytes(mode == 5 ? "30".repeat(32) : query.rawRequestSha256()))
                    .setScopedRequestFingerprint(bytes(SourceIssuerIntentCodec.scopedRequestCommitment(query)))
                    .setEffectivePropertiesSha256(bytes(SourceIssuerIntentCodec.propertiesCommitment(
                            query.effectiveProperties())))
                    .setAdmissionSha256(bytes(SourceIssuerIntentCodec.admissionCommitment(query, admitted, expiry)));
            if (query.origin() instanceof Session session) {
                value.setOrigin(SourceQueryOrigin.SOURCE_QUERY_ORIGIN_SESSION)
                        .setSessionId(SourceIssuerIntentCodec.sessionId(session.session()))
                        .setSessionRevision(session.revision());
            } else if (query.origin() instanceof ScheduledRun run) {
                value.setOrigin(SourceQueryOrigin.SOURCE_QUERY_ORIGIN_SCHEDULED_RUN)
                        .setMaintenanceEpoch(run.term().epoch())
                        .setHolderGeneration(run.term().holderGeneration())
                        .setHolderToken(run.term().holderToken());
                value.getScheduledRunBuilder().setRuleId(run.ruleId()).setRuleRevision(run.ruleRevision())
                        .setAuthorizationRevision(run.authorizationRevision())
                        .setScheduledEpochSecond(run.scheduledAt().getEpochSecond());
            } else if (query.origin() instanceof ScheduledQuality read) {
                value.setOrigin(SourceQueryOrigin.SOURCE_QUERY_ORIGIN_SCHEDULED_QUALITY)
                        .setMaintenanceEpoch(read.epoch())
                        .setHolderGeneration(read.holderGeneration())
                        .setHolderToken(read.holderToken());
            } else {
                value.setOrigin(SourceQueryOrigin.SOURCE_QUERY_ORIGIN_ORDINARY);
            }
            alterObservation.accept(value);
            if (mode == 37) value.setExpiresAt(at(expires).toBuilder().setEpochSecond(Long.MAX_VALUE));
            out.onNext(ReadSourceQueryAdmissionResponse.newBuilder().setObservation(value).build());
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
            var clientIdentity = authority.issue("actor", "localhost", false);
            service.selfCertificate = fingerprint(clientIdentity.certificateChain());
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

    private static DraftIntent original() {
        var projection = new CatalogProjection("lake", "lance", "inc", CatalogType.CONNECTOR,
                CatalogState.ACTIVE, CatalogUse.SERVING, 1, List.of("tenant"), Optional.empty(), Optional.empty());
        var target = new TransferTarget(new ExactObjectRevision.Target(StorageType.S3, "44".repeat(32),
                "private/config", 42), "15".repeat(32));
        var owner = new DdlOwner(new ExecutionAnchor("create-catalog", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "19".repeat(32), 1);
        return new DraftIntent("create-catalog", "tenant", "writer", owner, Optional.empty(),
                new CatalogDraft(projection, target, "2c".repeat(32)));
    }

    private static MetaCallDeadline workflow(Instant deadline) {
        return MetaCallDeadline.start(deadline, Duration.ofSeconds(15));
    }

    private static AnchorInstant at(Instant time) {
        return AnchorInstant.newBuilder().setEpochSecond(time.getEpochSecond()).setNano(time.getNano()).build();
    }

    private static ByteString bytes(String hex) { return ByteString.copyFrom(HexFormat.of().parseHex(hex)); }
    private static RaftLogId log() { return RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(8).build(); }
}
