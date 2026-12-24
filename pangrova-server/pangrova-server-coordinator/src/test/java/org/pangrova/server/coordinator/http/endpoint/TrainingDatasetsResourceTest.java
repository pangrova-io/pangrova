package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation.Action;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;
import org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan;
import org.pangrova.coordinator.feature.TrainingDatasetReadService;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService.SourceVersion;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService.VersionDescription;

import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetsResourceTest {

    @Test
    void annotationEventRequiresAnExactAnchorAndNeverAcceptsAnActorFromTheCallerBody() {
        var request = JsonMapperFactory.create().createObjectNode()
                .put("eventId", "1d121460-d041-4244-a27a-33c5407136b3")
                .put("annotationId", "eb14b672-d704-4af8-b107-3abde6cb66d8")
                .putNull("predecessor").put("action", "SUBMIT").put("annotationSha256", "a".repeat(64));
        var target = request.putObject("target").put("manifestSha256", "b".repeat(64))
                .put("mediaRootSha256", "c".repeat(64)).put("memberId", "相机-1")
                .put("offset", 4_294_967_296L).put("length", 2).put("taxonomySha256", "d".repeat(64));
        var parsed = TrainingDatasetsResource.parseExternalMediaAnnotation(request);
        assertThat(parsed.action()).isEqualTo(Action.SUBMIT);
        assertThat(parsed.target().memberId()).isEqualTo("相机-1");
        assertThat(parsed.target().offset()).isEqualTo(4_294_967_296L);
        assertThatThrownBy(() -> TrainingDatasetsResource.parseExternalMediaAnnotation(
                request.deepCopy().put("actor", "another-user"))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingDatasetsResource.parseExternalMediaAnnotation(
                request.deepCopy().put("action", "APPROVE"))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingDatasetsResource.parseExternalMediaAnnotation(
                request.deepCopy().put("annotationId", "0-0-0-0-0"))).isInstanceOf(IllegalArgumentException.class);
        var current = "1f586201-b862-4172-809f-870c204436eb";
        var historical = "2c80fb24-75da-45a6-b8df-ff2d651cb618";
        var withdraw = request.deepCopy().put("action", "WITHDRAW").put("predecessor", current)
                .put("withdrawalOf", historical);
        assertThat(TrainingDatasetsResource.parseExternalMediaAnnotation(withdraw).withdrawalOf().toString())
                .isEqualTo(historical);
        assertThatThrownBy(() -> TrainingDatasetsResource.parseExternalMediaAnnotation(
                withdraw.deepCopy().put("withdrawalOf", current))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingDatasetsResource.parseExternalMediaAnnotation(
                withdraw.deepCopy().put("action", "APPROVE"))).isInstanceOf(IllegalArgumentException.class);
        target.put("objectPath", "hidden");
        assertThatThrownBy(() -> TrainingDatasetsResource.parseExternalMediaAnnotation(request))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void externalMediaRequestRequiresExactRootsAndABoundedWindow() throws Exception {
        var mapper = JsonMapperFactory.create();
        var request = mapper.createObjectNode().put("manifestSha256", "a".repeat(64))
                .put("mediaRootSha256", "b".repeat(64)).put("memberId", "sample").put("offset", 10L).put("length", 11);
        var parsed = TrainingDatasetsResource.parseExternalMediaWindow(request);
        assertThat(parsed.memberId()).isEqualTo("sample");
        assertThat(parsed.window().offset()).isEqualTo(10);
        assertThat(parsed.window().length()).isEqualTo(11);
        var oversize = request.deepCopy().put("length", 65537);
        assertThatThrownBy(() -> TrainingDatasetsResource.parseExternalMediaWindow(oversize))
                .isInstanceOf(IllegalArgumentException.class);
        var foreignObject = request.deepCopy().put("objectKey", "x");
        assertThatThrownBy(() -> TrainingDatasetsResource.parseExternalMediaWindow(foreignObject))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void batchMediaKeepsOriginalMemberAndRejectsForeignCoordinatesAndDuplicateGlobalIds() {
        var mapper = JsonMapperFactory.create();
        var request = mapper.createObjectNode().put("manifestSha256", "a".repeat(64))
                .put("mediaRootSha256", "b".repeat(64));
        var windows = request.putArray("windows");
        var original = windows.addObject().put("memberId", "cam").put("requestId", "frame-2")
                .put("offset", 10L).put("length", 11);
        var parsed = TrainingDatasetsResource.parseExternalMediaWindows(request);
        assertThat(parsed.windows()).singleElement().satisfies(window -> {
            assertThat(window.memberId()).isEqualTo("cam");
            assertThat(window.request().requestId()).isEqualTo("frame-2");
            assertThat(window.request().window().length()).isEqualTo(11);
        });
        windows.add(original.deepCopy().put("memberId", "other-cam"));
        assertThatThrownBy(() -> TrainingDatasetsResource.parseExternalMediaWindows(request))
                .hasMessageContaining("Duplicate");
        windows.remove(1);
        original.put("objectKey", "not-a-client-coordinate");
        assertThatThrownBy(() -> TrainingDatasetsResource.parseExternalMediaWindows(request))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void binaryMediaEnvelopeHasBoundedReceiptsAndOriginalUnsignedBytes() throws Exception {
        byte[] sample = {(byte) 0xff, 0, 13, 10};
        var selected = new org.pangrova.coordinator.feature.DatasetExternalMediaWindowBatch.SelectedPart("cam",
                new org.pangrova.coordinator.feature.DatasetExternalMediaWindowBatch.Part(
                        "frame", 4_294_967_298L, sample.length, sample, Sha256Digests.sha256Hex(sample), "complete"));
        var result = new TrainingDatasetReadService.ExternalMediaWindows("a".repeat(64),
                "b".repeat(64), List.of(selected));
        var envelope = DatasetMediaWindowEnvelope.create(result);
        var output = new java.io.ByteArrayOutputStream();
        envelope.output().write(output);
        byte[] encoded = output.toByteArray();
        assertThat(envelope.length()).isEqualTo(encoded.length);
        var source = new java.io.DataInputStream(new java.io.ByteArrayInputStream(encoded));
        assertThat(source.readNBytes(8)).isEqualTo("PGMW0001".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        int size = source.readInt();
        var receipt = JsonMapperFactory.create().readTree(source.readNBytes(size));
        assertThat(receipt.path("manifestSha256").textValue()).isEqualTo("a".repeat(64));
        assertThat(receipt.path("windows").get(0).path("offset").longValue()).isEqualTo(4_294_967_298L);
        assertThat(receipt.path("windows").get(0).path("memberId").textValue()).isEqualTo("cam");
        assertThat(receipt.path("windows").get(0).has("data")).isFalse();
        assertThat(source.readNBytes(sample.length)).isEqualTo(sample);
        assertThat(source.read()).isEqualTo(-1);
    }

    @Test
    void qualityResponseCarriesOnlyPassingMetadataAndNeverCachesIt() throws Exception {
        var decision = new org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision(
                "dataset-media-exact-v1", "b".repeat(64), "c".repeat(64), "d".repeat(64),
                List.of("TRAINING"), java.util.Map.of("TRAIN", 2));
        var response = TrainingDatasetsResource.externalMediaQualityResponse("a".repeat(64), Optional.of(decision));
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getHeaderString("Cache-Control")).contains("no-store");
        var payload = JsonMapperFactory.create().valueToTree(response.getEntity());
        assertThat(payload.path("manifestSha256").textValue()).isEqualTo("a".repeat(64));
        assertThat(payload.path("decision").path("proofRootSha256").textValue()).isEqualTo("c".repeat(64));
        assertThat(payload.path("decision").path("splitCounts").path("TRAIN").intValue()).isEqualTo(2);
        assertThat(payload.path("decision").has("objectKey")).isFalse();
        assertThat(payload.path("decision").has("similarityEvidence")).isFalse();
        assertThat(payload.path("decision").has("sliceDigestsSha256")).isFalse();

        var evidence = new org.pangrova.ai.control.feature.DatasetSimilarityReviewEvidence(
                "1".repeat(64), "2".repeat(64), "review-1", "COSINE_DISTANCE_PPM", 250_000, List.of("AUDIO", "TEXT"));
        var reviewed = new org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision(
                decision.algorithm(), decision.definitionSha256(), decision.proofRootSha256(), decision.policySha256(),
                decision.allowedUses(), decision.splitCounts(), evidence).withSliceDigests("3".repeat(64));
        var reviewedResponse = TrainingDatasetsResource.externalMediaQualityResponse("a".repeat(64),
                Optional.of(reviewed));
        assertThat(reviewedResponse.getHeaderString("Cache-Control")).contains("no-store");
        var reviewedDecision = JsonMapperFactory.create().valueToTree(reviewedResponse.getEntity()).path("decision");
        assertThat(reviewedDecision.path("sliceDigestsSha256").textValue()).isEqualTo("3".repeat(64));
        var reviewPayload = reviewedDecision.path("similarityEvidence");
        assertThat(reviewPayload.path("modelSha256").textValue()).isEqualTo("1".repeat(64));
        assertThat(reviewPayload.path("modalities")).hasSize(2);


        var absent = TrainingDatasetsResource.externalMediaQualityResponse("a".repeat(64), Optional.empty());
        assertThat(absent.getStatus()).isEqualTo(404);
        assertThat(absent.getHeaderString("Cache-Control")).contains("no-store");
        assertThat(absent.hasEntity()).isFalse();
    }

    @Test
    void backgroundMergeRequiresOneExplicitBoundedKeyAndPreference() {
        assertThat(TrainingDatasetsResource.asynchronousMerge(null, null)).isFalse();
        assertThat(TrainingDatasetsResource.asynchronousMerge("respond-async", "unique-key")).isTrue();
        assertThatThrownBy(() -> TrainingDatasetsResource.asynchronousMerge(null, "key"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingDatasetsResource.asynchronousMerge("respond-async", null))
                .isInstanceOf(IllegalArgumentException.class);
        for (var invalid : List.of("", "key key", "key,key", "x".repeat(257))) {
            assertThatThrownBy(() -> TrainingDatasetsResource.asynchronousMerge("respond-async", invalid))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> TrainingDatasetsResource.asynchronousMerge("respond-async, other", "key"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void acceptedMergeBindsTheTenantVersionManifestAndSignedOriginalOwner() {
        var endpoint = new org.pangrova.common.client.query.QueryOwnerEndpoint("owner", "instance", "host", 8080);
        try (var peers = new QueryPeerRouting("a".repeat(64))) {
            var receipts = new TrainingDatasetsResource.MergeReceipts(() -> endpoint, peers);
            var key = new Key(new TrainingDatasetId("tenant", "lake", "raw", "events"), 1);
            var other = new Key(new TrainingDatasetId("other", "lake", "raw", "events"), 1);
            String manifest = "a".repeat(64);
            var original = receipts.issue("alice", "first", key, manifest, "key");
            var ticket = original.ownerEndpoint().routeTicket();
            assertThat(peers.authenticatesReceipt(ticket, "first", "alice")).isTrue();
            assertThat(peers.authenticatesReceipt(ticket, "first", "mallory")).isFalse();
            assertThat(peers.authenticatesReceipt(ticket, "other", "alice")).isFalse();
            var replay = receipts.issue("alice", "replay", key, manifest, "key");
            assertThat(replay.idempotencyKeyDigest()).isEqualTo(original.idempotencyKeyDigest())
                    .isNotEqualTo(QueryRequestFingerprint.keyDigest("key"));
            assertThat(replay.requestFingerprint()).isEqualTo(original.requestFingerprint());
            for (var conflict : List.of(receipts.issue("alice", "id", other, manifest, "key"),
                    receipts.issue("alice", "id", new Key(key.id(), 2), manifest, "key"),
                    receipts.issue("alice", "id", key, "b".repeat(64), "key"))) {
                assertThat(conflict.idempotencyKeyDigest()).isEqualTo(original.idempotencyKeyDigest());
                assertThat(conflict.requestFingerprint()).isNotEqualTo(original.requestFingerprint());
            }
        }
    }

    @Test
    void mergeRequiresOnlyTheOriginalManifest() {
        var request = JsonMapperFactory.create().createObjectNode().put("manifestSha256", "a".repeat(64));
        assertThat(TrainingDatasetsResource.requestManifest(request)).isEqualTo("a".repeat(64));
        assertThatThrownBy(() -> TrainingDatasetsResource.requestManifest(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingDatasetsResource.requestManifest(request.deepCopy().put("workerId", "other")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingDatasetsResource.requestManifest(request.deepCopy().put("manifestSha256", "x")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static final String BODY = """
            {"catalog":"lake","schema":"training","name":"samples","version":1,
             "manifestSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
             "split":"all","epoch":0,"orderVersion":"artifact-manifest-order-v1",
             "start":0,"stop":3,"columns":["label","id"]}
            """;

    @Test
    void retainedBlobWindowAcceptsOnlyBoundedExactDatasetRequests() throws Exception {
        var mapper = JsonMapperFactory.create();
        var hash = "a".repeat(64);
        var request = """
                {"manifestSha256":"%s","column":"media","rowId":7,"offset":0,"length":65536}
                """.formatted(hash);
        var scope = TrainingDatasetsResource.parseBlobWindow(mapper.readTree(request));
        assertThat(scope.manifestSha256()).isEqualTo(hash);
        assertThat(scope.window().rowId()).isEqualTo(7);
        assertThat(scope.window().length()).isEqualTo(65536);
        for (String invalid : List.of(request.replace("65536", "65537"),
                request.replace("65536", "0.5"), request.replace(":7", ":-7"),
                request.replace("\"offset\":0", "\"offset\":9223372036854775807"),
                request.replace("column", "unknown"), request.replace(hash, "latest"))) {
            assertThatThrownBy(() -> TrainingDatasetsResource.parseBlobWindow(mapper.readTree(invalid)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void retainedBlobRestPreservesExactSourceAndDistinctBinaryEmptyAndNull() {
        var request = new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow("media", 7, 0, 0);
        var source = "a".repeat(64);
        var manifest = "b".repeat(64);
        var empty = new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobPage(
                0, com.google.protobuf.ByteString.EMPTY);
        var bytes = com.google.protobuf.ByteString.copyFrom(new byte[] {0, (byte) 0xff});
        var data = new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobPage(2, bytes);
        var withData = new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow("media", 7, 0, 2);
        var nullCell = TrainingDatasetsResource.BlobWindowResponse.from(
                new TrainingDatasetReadService.RetainedBlobWindow(manifest, request.response(source, Optional.empty())));
        var emptyCell = TrainingDatasetsResource.BlobWindowResponse.from(
                new TrainingDatasetReadService.RetainedBlobWindow(manifest, request.response(source, Optional.of(empty))));
        var dataCell = TrainingDatasetsResource.BlobWindowResponse.from(
                new TrainingDatasetReadService.RetainedBlobWindow(manifest, withData.response(source, Optional.of(data))));
        var mapper = JsonMapperFactory.create();
        com.fasterxml.jackson.databind.JsonNode json = mapper.valueToTree(dataCell);
        assertThat(json.size()).isEqualTo(5);
        assertThat(json.get("manifestSha256").textValue()).isEqualTo(manifest);
        assertThat(json.get("sourceManifestSha256").textValue()).isEqualTo(source);
        assertThat(json.get("isNull").booleanValue()).isFalse();
        assertThat(json.get("sizeBytes").longValue()).isEqualTo(2);
        assertThat(Base64.getDecoder().decode(json.get("dataBase64").textValue())).isEqualTo(bytes.toByteArray());
        assertThat(nullCell.isNull()).isTrue();
        assertThat(nullCell.sizeBytes()).isNull();
        assertThat(nullCell.dataBase64()).isNull();
        assertThat(emptyCell.isNull()).isFalse();
        assertThat(emptyCell.sizeBytes()).isZero();
        assertThat(emptyCell.dataBase64()).isEmpty();
    }

    @Test
    void pageMetadataContainsOnlyExactGlobalRangeEchoAndBoundedCounters() throws Exception {
        var mapper = JsonMapperFactory.create();
        var body = mapper.readTree(BODY);
        var range = TrainingDatasetsResource.parseRange(body);
        var response = mapper.readTree(mapper.writeValueAsBytes(
                new TrainingDatasetReadService.NextPage(range, 2, 4096, 1)));
        assertThat(response.size()).isEqualTo(4);
        assertThat(response.get("range")).isEqualTo(body);
        assertThat(response.get("pageStop").longValue()).isEqualTo(2);
        assertThat(response.get("fullObjectBytes").longValue()).isEqualTo(4096);
        assertThat(response.get("objectCount").intValue()).isEqualTo(1);
        assertThatThrownBy(() -> new TrainingDatasetReadService.NextPage(range, 0, 4096, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrainingDatasetReadService.NextPage(range, 4, 4096, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrainingDatasetReadService.NextPage(range, 2, 0, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrainingDatasetReadService.NextPage(range, 2, 4096, 257))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void ordinarySnapshotDeadlineAtDeliveryRejectsAndClosesItsAcceptedLeaseOnlyOnce() {
        var deadline = Instant.parse("2026-01-01T01:00:00Z");
        var opened = snapshotReceipt(deadline);
        for (boolean accepted : List.of(true, false)) {
            var deliveries = new ArrayList<Object>();
            var closes = new AtomicInteger();
            TrainingDatasetsResource.resumeSnapshot(recordingResponse(deliveries, accepted), opened,
                    Clock.fixed(deadline, ZoneOffset.UTC), closes::incrementAndGet);
            assertThat(deliveries).singleElement().isInstanceOfSatisfying(WebApplicationException.class, rejected -> {
                assertThat(rejected.getResponse().getStatus()).isEqualTo(Response.Status.CONFLICT.getStatusCode());
                assertThat(rejected.getResponse().getEntity()).isNull();
                assertThat(rejected.getResponse().getHeaderString("Cache-Control")).isEqualTo("no-store");
            });
            assertThat(closes).hasValue(1);
        }
    }

    @Test
    void liveOrdinarySnapshotDeliversOriginalReceiptOrClosesOnceIfAlreadyResumed() {
        var deadline = Instant.parse("2026-01-01T01:00:00Z");
        var opened = snapshotReceipt(deadline);
        var clock = Clock.fixed(deadline.minusMillis(1), ZoneOffset.UTC);
        for (boolean accepted : List.of(true, false)) {
            var deliveries = new ArrayList<Object>();
            var closes = new AtomicInteger();
            TrainingDatasetsResource.resumeSnapshot(recordingResponse(deliveries, accepted), opened,
                    clock, closes::incrementAndGet);
            assertThat(deliveries).singleElement().isInstanceOfSatisfying(Response.class, response -> {
                assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
                assertThat(response.getHeaderString("Cache-Control")).isEqualTo("no-store");
                assertThat(response.getEntity()).isSameAs(opened);
            });
            assertThat(closes).hasValue(accepted ? 0 : 1);
        }
    }

    @Test
    void expiredOrdinarySnapshotStillRejectsIfOriginalCloseCannotBeRecorded() {
        var deadline = Instant.parse("2026-01-01T01:00:00Z");
        var deliveries = new ArrayList<Object>();
        var closes = new AtomicInteger();
        var closeFailure = new IllegalStateException("Original close temporarily unavailable");
        TrainingDatasetsResource.resumeSnapshot(recordingResponse(deliveries, true), snapshotReceipt(deadline),
                Clock.fixed(deadline, ZoneOffset.UTC), () -> {
                    closes.incrementAndGet();
                    throw closeFailure;
                });
        assertThat(deliveries).singleElement().isInstanceOfSatisfying(WebApplicationException.class, error ->
                assertThat(error.getSuppressed()).containsExactly(closeFailure));
        assertThat(closes).hasValue(1);
    }

    @Test
    void materializedRangeOnlyDeliversItsExactReceiptWhileItsIssuedLeaseIsLive() throws Exception {
        var deadline = Instant.parse("2026-01-01T01:00:00Z");
        var snapshot = snapshotReceipt(deadline);
        var range = TrainingDatasetsResource.parseRange(JsonMapperFactory.create().readTree(BODY));
        var opened = new TrainingDatasetReadService.OpenedRange(
                range, snapshot.readId(), snapshot.resultEndpoint(), deadline.toEpochMilli());
        assertOriginalDelivery(deadline, opened, "Training Dataset version is not readable",
                (response, clock, close) -> TrainingDatasetsResource.resumeRange(response, opened, clock, close));
    }

    @Test
    void eitherPhysicalPageRouteOnlyDeliversTheNestedSnapshotReceiptWhileItsIssuedLeaseIsLive() {
        var deadline = Instant.parse("2026-01-01T01:00:00Z");
        var token = new DatasetPhysicalSplitPlan.Checkpoint("b".repeat(64), "c".repeat(64), -1).token();
        var scope = new TrainingDatasetReadService.PhysicalPageScope(
                "lake", "training", "samples", 1, "d".repeat(64), List.of("id"), token, 128);
        var opened = new TrainingDatasetReadService.OpenedPhysicalPage(snapshotReceipt(deadline), scope);
        assertOriginalDelivery(deadline, opened, "Dataset snapshot version is not readable",
                (response, clock, close) -> TrainingDatasetsResource.resumePhysicalPage(response, opened, clock, close));
    }

    @Test
    void historyEnrollmentOnlyAcceptsAnOriginalCommitAndDefinition() throws Exception {
        var body = JsonMapperFactory.create().createObjectNode().put("originalCommitExecutionId", "cdc-orders-1");
        body.putObject("definition").put("read_strategy", "SNAPSHOT");
        var enrollment = TrainingDatasetsResource.parseHistoryEnrollment(body);
        assertThat(enrollment.executionId()).isEqualTo("cdc-orders-1");
        assertThat(JsonMapperFactory.create().readTree(enrollment.definition())).isEqualTo(body.get("definition"));
        assertThatThrownBy(() -> TrainingDatasetsResource.parseHistoryEnrollment(body.deepCopy().put("shard", "x")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingDatasetsResource.parseHistoryEnrollment(body.put("originalCommitExecutionId",
                " "))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void retainedRangeOwnsItsBatchesAndRequiresTheDeclaredCount() {
        var source = new TrainingDatasetsResource.HistorySource("orders", "lake", "db", "events", 2, "a");
        var batch = new TrainingDatasetsResource.HistoryBatch(0, source);
        var selected = new java.util.ArrayList<>(List.of(batch));
        var range = new TrainingDatasetsResource.HistoryRange(1, selected);
        selected.clear();
        assertThat(range.batches()).containsExactly(batch);
        assertThatThrownBy(() -> range.batches().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> new TrainingDatasetsResource.HistoryRange(1, selected))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void intervalRequiresBothRequestedEndpointsAndNeverAcceptsStorageSelectors() {
        var first = new TrainingDatasetsResource.HistorySource("orders", "lake", "db", "events", 2, "z");
        var last = new TrainingDatasetsResource.HistorySource("orders", "lake", "db", "events", 2, "a");
        var body = JsonMapperFactory.create().createObjectNode().put("lastExecutionId", "a");
        assertThat(TrainingDatasetsResource.historyInterval(body).first()).isEmpty();
        var interval = TrainingDatasetsResource.historyInterval(body.put("firstExecutionId", "z"));
        var range = TrainingDatasetsResource.historyRange(interval, List.of(first, last));
        assertThat(range.batchCount()).isEqualTo(2);
        assertThat(range.batches()).extracting(TrainingDatasetsResource.HistoryBatch::ordinal).containsExactly(0, 1);
        for (var unreadable : List.of(List.of(last, first), List.of(first), List.of(last),
                List.<TrainingDatasetsResource.HistorySource>of())) {
            assertThatThrownBy(() -> TrainingDatasetsResource.historyRange(interval, unreadable))
                    .isInstanceOf(jakarta.ws.rs.NotFoundException.class);
        }
        assertThatThrownBy(() -> TrainingDatasetsResource.historyInterval(body.deepCopy().put("offset", 4)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingDatasetsResource.historyInterval(body.putNull("firstExecutionId")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void progressExposesOnlyTheSelectedBatchAndExactActiveBase() throws Exception {
        var mapper = JsonMapperFactory.create();
        var first = new TrainingDatasetReadService.CommittedBatch("first", 2);
        var next = new TrainingDatasetReadService.CommittedBatch("next", 3);
        for (var progress : List.of(new TrainingDatasetReadService.CommittedProgress(first, 2, 1, 88, 2, 0),
                new TrainingDatasetReadService.CommittedProgress(first, 2, 1, 88, 3, 2),
                new TrainingDatasetReadService.CommittedProgress(next, 1, 1, 42, 3, 2))) {
            var batch = progress.batch();
            var source = new TrainingDatasetsResource.HistorySource("orders", "lake", "db", "events",
                    batch.baseSnapshotId(), batch.executionId());
            var receipt = new TrainingDatasetsResource.HistoryProgress(source, progress);
            var json = mapper.readTree(mapper.writeValueAsBytes(receipt));
            assertThat(json.size()).isEqualTo(7);
            assertThat(json.get("source")).isEqualTo(mapper.readTree(mapper.writeValueAsBytes(source)));
            assertThat(json.get("committedRows").longValue()).isEqualTo(progress.committedRows());
            assertThat(json.get("committedStages").longValue()).isEqualTo(progress.committedStages());
            assertThat(json.get("committedBytes").longValue()).isEqualTo(progress.committedBytes());
            assertThat(json.get("baseVersion").longValue()).isEqualTo(progress.baseVersion());
            assertThat(json.get("baseRowCount").longValue()).isEqualTo(progress.baseRowCount());
            if (batch == first && progress.baseVersion() == 3) {
                assertThat(json.get("mergedIntoVersion").longValue()).isEqualTo(3L);
            } else {
                assertThat(json.get("mergedIntoVersion").isNull()).isTrue();
            }
            var other = new TrainingDatasetsResource.HistorySource("orders", "lake", "db", "events",
                    batch.baseSnapshotId(), "another");
            assertThatThrownBy(() -> new TrainingDatasetsResource.HistoryProgress(other, progress))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void headSelectionOnlyUsesTheResolvedCheckpointAndItsOwnBase() throws Exception {
        var source = new TrainingDatasetsResource.HistorySource("orders", "lake", "db", "events", 2, "commit-1");
        var mapper = JsonMapperFactory.create();
        var request = mapper.createObjectNode();
        var definition = request.putObject("definition").put("read_strategy", "SNAPSHOT");
        var enrolled = TrainingDatasetsResource.headEnrollment(request, source);
        assertThat(enrolled.executionId()).isEqualTo("commit-1");
        assertThat(mapper.readTree(enrolled.definition()).path("source_snapshots").path("lake.db.events").asText())
                .isEqualTo("2");
        assertThat(definition.has("source_snapshots")).isFalse();
        var forged = request.deepCopy().put("originalCommitExecutionId", "another");
        assertThatThrownBy(() -> TrainingDatasetsResource.headEnrollment(forged, source))
                .isInstanceOf(IllegalArgumentException.class);
        definition.putObject("source_snapshots").put("lake.db.events", "2");
        assertThatThrownBy(() -> TrainingDatasetsResource.headEnrollment(request, source))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void historyStagesAreWholeAndOnlyCompletedStagesHaveSuccessors() {
        var body = JsonMapperFactory.create().createObjectNode().put("manifestSha256", "a".repeat(64))
                .putNull("checkpointToken");
        var first = new DatasetPhysicalSplitPlan.Checkpoint("b".repeat(64), "c".repeat(64), -1);
        assertThat(TrainingDatasetsResource.parseHistoryStage(body, false).checkpoint()).isEmpty();
        assertThatThrownBy(() -> TrainingDatasetsResource.parseHistoryStage(body, true))
                .isInstanceOf(IllegalArgumentException.class);
        body.put("checkpointToken", first.token());
        assertThat(TrainingDatasetsResource.parseHistoryStage(body, false).checkpoint()).contains(first);
        assertThatThrownBy(() -> TrainingDatasetsResource.parseHistoryStage(body, true))
                .isInstanceOf(IllegalArgumentException.class);
        var done = new DatasetPhysicalSplitPlan.Checkpoint(first.planSha256(), first.memberId(), -1, true);
        body.put("checkpointToken", done.token());
        assertThat(TrainingDatasetsResource.parseHistoryStage(body, true).checkpoint()).contains(done);
        assertThatThrownBy(() -> TrainingDatasetsResource.parseHistoryStage(body, false))
                .isInstanceOf(IllegalArgumentException.class);
        body.put("checkpointToken", new DatasetPhysicalSplitPlan.Checkpoint(first.planSha256(), first.memberId(),
                0).token());
        assertThatThrownBy(() -> TrainingDatasetsResource.parseHistoryStage(body, false))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void lostOrExpiredHistoryAdmissionClosesOnlyItsOriginalLease() {
        var deadline = Instant.parse("2026-01-01T01:00:00Z");
        var token = new DatasetPhysicalSplitPlan.Checkpoint("b".repeat(64), "c".repeat(64), -1).token();
        var progress = new org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec.IndexProgress(
                2, "d".repeat(64), 5, 2, 3, "e".repeat(64));
        var receipt = new TrainingDatasetsResource.HistoryStage(snapshotReceipt(deadline), token, progress);
        var serialized = JsonMapperFactory.create().valueToTree(receipt).path("indexProgress");
        assertThat(serialized.size()).isEqualTo(6);
        assertThat(serialized.path("indexedSstables").asInt()).isEqualTo(3);
        assertOriginalDelivery(deadline, receipt, "Dataset snapshot version is not readable",
                (response, clock, close) -> TrainingDatasetsResource.resumeHistoryStage(response, receipt, clock, close));
    }

    @FunctionalInterface
    private interface ReceiptDelivery {
        void resume(AsyncResponse response, Clock clock, Runnable close);
    }

    private static void assertOriginalDelivery(Instant deadline, Object opened, String conflict, ReceiptDelivery deliver) {
        for (boolean accepted : List.of(true, false)) {
            var deliveries = new ArrayList<Object>();
            var closes = new AtomicInteger();
            deliver.resume(recordingResponse(deliveries, accepted), Clock.fixed(deadline.minusMillis(1), ZoneOffset.UTC),
                    closes::incrementAndGet);
            assertThat(deliveries).singleElement().isInstanceOfSatisfying(Response.class, live -> {
                assertThat(live.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
                assertThat(live.getHeaderString("Cache-Control")).isEqualTo("no-store");
                assertThat(live.getEntity()).isSameAs(opened);
            });
            assertThat(closes).hasValue(accepted ? 0 : 1);
            deliveries.clear();
            closes.set(0);
            deliver.resume(recordingResponse(deliveries, accepted), Clock.fixed(deadline, ZoneOffset.UTC),
                    closes::incrementAndGet);
            assertThat(deliveries).singleElement().isInstanceOfSatisfying(WebApplicationException.class, expired -> {
                assertThat(expired.getMessage()).isEqualTo(conflict);
                assertThat(expired.getResponse().getStatus()).isEqualTo(Response.Status.CONFLICT.getStatusCode());
                assertThat(expired.getResponse().getHeaderString("Cache-Control")).isEqualTo("no-store");
                assertThat(expired.getResponse().getEntity()).isNull();
            });
            assertThat(closes).hasValue(1);
        }
    }

    private static TrainingDatasetReadService.OpenedSnapshot snapshotReceipt(Instant deadline) {
        return new TrainingDatasetReadService.OpenedSnapshot("a".repeat(64),
                "3dfc4381-7e6b-4842-b637-47add7120d5e", new ResultEndpoint("localhost", 9090, "ticket", "grpc"),
                deadline.toEpochMilli());
    }

    private static AsyncResponse recordingResponse(List<Object> deliveries, boolean accepted) {
        return (AsyncResponse) Proxy.newProxyInstance(AsyncResponse.class.getClassLoader(),
                new Class<?>[] {AsyncResponse.class}, (proxy, method, args) -> {
                    if (!method.getName().equals("resume")) throw new AssertionError(method.getName());
                    deliveries.add(args[0]);
                    return accepted;
                });
    }

    @Test
    void privatePhysicalRoutesUseCanonicalImmutablePageIdentity() throws Exception {
        var mapper = JsonMapperFactory.create();
        var manifest = "a".repeat(64);
        var token = new org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan.Checkpoint(
                "b".repeat(64), "c".repeat(64), 9).token();
        var initial = mapper.createObjectNode().put("manifestSha256", manifest).putNull("checkpointToken");
        assertThat(TrainingDatasetsResource.parsePhysical(initial, false).checkpoint()).isEmpty();
        var page = mapper.createObjectNode().put("manifestSha256", manifest).put("checkpointToken", token)
                .put("maxRows", 128);
        var request = TrainingDatasetsResource.parsePhysical(page, true);
        assertThat(request.checkpoint().orElseThrow().token()).isEqualTo(token);
        assertThat(request.maxRows()).isEqualTo(128);
        assertThat(request.columns()).isEmpty();
        page.putArray("columns").add("media").add("id");
        var projected = TrainingDatasetsResource.parsePhysical(page, true);
        assertThat(projected.columns().orElseThrow()).containsExactly("media", "id");
        var complete = new TrainingDatasetReadService.PhysicalMember(manifest, "b".repeat(64), null, true);
        var response = mapper.readTree(mapper.writeValueAsBytes(complete));
        assertThat(response.get("complete").asBoolean()).isTrue();
        assertThat(response.get("checkpointToken").isNull()).isTrue();
    }

    @Test
    void physicalMemberMetadataPageCarriesIndependentStartsAndContinuation() throws Exception {
        var mapper = JsonMapperFactory.create();
        var manifest = "a".repeat(64);
        var plan = "b".repeat(64);
        var first = new org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan.Checkpoint(plan, "c".repeat(64), -1);
        var second = new org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan.Checkpoint(plan, "d".repeat(64), -1);
        var initial = mapper.createObjectNode().put("manifestSha256", manifest).putNull("after").put("limit", 2);
        assertThat(TrainingDatasetsResource.parsePhysicalMembers(initial).after()).isEmpty();
        var page = new TrainingDatasetReadService.PhysicalMemberPage(manifest, plan,
                List.of(first.token(), second.token()), second.memberId());
        var response = mapper.readTree(mapper.writeValueAsBytes(page));
        assertThat(response.get("checkpointTokens")).isEqualTo(
                mapper.valueToTree(List.of(first.token(), second.token())));
        var request = initial.deepCopy();
        request.putObject("after").put("planSha256", response.get("planSha256").asText())
                .put("lastMemberId", response.get("nextMemberId").asText());
        var continuation = TrainingDatasetsResource.parsePhysicalMembers(request);
        assertThat(continuation.limit()).isEqualTo(2);
        assertThat(continuation.after().orElseThrow().lastMemberId()).isEqualTo(second.memberId());
        assertThat(continuation.after().orElseThrow().planSha256()).isEqualTo(plan);
    }

    @Test
    void versionMetadataOwnsImmutableColumnAndSplitSnapshots() {
        var columns = new java.util.ArrayList<>(java.util.List.of("id"));
        var counts = new java.util.HashMap<>(java.util.Map.of("all", 3L));
        var source = new SourceVersion("lake.raw.samples", "ICEBERG", "1");
        var sources = new ArrayList<>(List.of(source));
        var metadata = new TrainingDatasetsResource.VersionMetadata("lake", "training", "samples", 1,
                "PUBLISHED", "generation", "manifest", "schema", columns, counts,
                "artifact-manifest-order-v1", 0, 1000, "job", "MATERIALIZED", "MATERIALIZED_RANGE", sources, null);
        columns.clear();
        counts.clear();
        sources.clear();
        assertThat(metadata.columns()).containsExactly("id");
        assertThat(metadata.splitRowCounts()).containsEntry("all", 3L);
        assertThat(metadata.sourceVersions()).containsExactly(source);
        assertThatThrownBy(() -> metadata.columns().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> metadata.splitRowCounts().clear()).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void publicLineageWireIsCanonicalBoundedAndContainsNoPhysicalAuthority() throws Exception {
        var mapper = JsonMapperFactory.create();
        var metadata = lineageMetadata();
        var json = mapper.readTree(mapper.writeValueAsBytes(metadata));
        assertThat(json.get("sourceVersions")).isEqualTo(mapper.readTree("""
                [{"sourceId":"lake.raw.a","format":"ICEBERG","snapshot":"9007199254740993"},
                 {"sourceId":"lance_schema.db.records","format":"LANCE","snapshot":"1"}]
                """));
        assertThat(json.get("state").asText()).isEqualTo("DEFINED");
        assertThat(json.has("arrowSchema")).isFalse();
        assertThat(json.get("manifestSha256").isNull()).isTrue();
        assertThat(json.get("splitRowCounts").isNull()).isTrue();
        assertThat(json.get("orderVersion").isNull()).isTrue();
        assertThat(mapper.writeValueAsString(metadata)).doesNotContain(
                "private-location", "private-uuid", "private-schema", "private-pin");
        assertThatThrownBy(() -> metadata.sourceVersions().clear()).isInstanceOf(UnsupportedOperationException.class);

        assertThatThrownBy(() -> new TrainingDatasetsResource.VersionMetadata("lake", "training", "samples", 7,
                "DEFINED", null, null, "a".repeat(64), List.of("id"), null,
                null, null, 1893456000000L, null, "SNAPSHOT", "SNAPSHOT_SQL", null, null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TrainingDatasetsResource.VersionMetadata("lake", "training", "samples", 7,
                "DEFINED", null, null, "a".repeat(64), List.of("id"), null,
                null, null, 1893456000000L, null, "SNAPSHOT", "SNAPSHOT_SQL", List.of(), null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void fixedTensorMetadataContainsOnlyThePublishedLogicalLayout() throws Exception {
        var source = new SourceVersion("lake.raw.samples", "ICEBERG", "1");
        var tensor = new org.pangrova.coordinator.feature.TrainingDatasetTensorLayout(
                "depth", "uint16", List.of(2, 3), List.of("height", "width"), "big", "mm", 12);
        var metadata = new TrainingDatasetsResource.VersionMetadata("lake", "training", "samples", 7,
                "PUBLISHED", null, "a".repeat(64), "b".repeat(64), List.of("depth"), null,
                null, null, 1893456000000L, null, "SNAPSHOT", "SNAPSHOT_SQL", List.of(source), null, null,
                List.of(tensor), List.of());
        var mapper = JsonMapperFactory.create();
        var tree = mapper.readTree(mapper.writeValueAsBytes(metadata));
        assertThat(tree.path("tensorColumns")).isEqualTo(mapper.readTree("""
                [{"column":"depth","dtype":"uint16","shape":[2,3],"axes":["height","width"],
                  "byteOrder":"big","unit":"mm","byteLength":12}]
                """));
        assertThat(mapper.readTree(mapper.writeValueAsBytes(lineageMetadata())).has("tensorColumns")).isFalse();
        assertThatThrownBy(() -> new TrainingDatasetsResource.VersionMetadata("lake", "training", "samples", 7,
                "PUBLISHED", null, "a".repeat(64), "b".repeat(64), List.of("another"), null,
                null, null, 1893456000000L, null, "SNAPSHOT", "SNAPSHOT_SQL", List.of(source), null, null,
                List.of(tensor), List.of())).hasMessageContaining("exact snapshot projection");
    }

    static TrainingDatasetsResource.VersionMetadata lineageMetadata() {
        var definition = new Definition(new Key(new TrainingDatasetId("tenant", "lake", "training", "samples"), 7),
                new Source("lake.raw.a", "9007199254740993", "ICEBERG", "private-uuid",
                        "file:/private-location", "private-schema"),
                List.of("id"), Base64.getEncoder().encodeToString(new byte[] {1}),
                Sha256Digests.sha256Hex(new byte[] {1}), Instant.ofEpochMilli(1893456000000L),
                "private-pin", TrainingDatasetReadStrategy.SNAPSHOT, "a".repeat(64));
        var version = new Version(definition, TrainingDatasetState.DEFINED, TrainingDatasetPinState.ABSENT, Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty());
        var primary = new SourceVersion("lake.raw.a", "ICEBERG", "9007199254740993");
        var secondary = new SourceVersion("lance_schema.db.records", "LANCE", "1");
        var mutable = new ArrayList<>(List.of(primary, secondary));
        var description = new VersionDescription(version, mutable);
        mutable.clear();
        assertThat(description.sourceVersions()).containsExactly(primary, secondary);
        assertThatThrownBy(() -> new VersionDescription(version, List.of(secondary, primary)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new VersionDescription(version, List.of(primary, primary)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new VersionDescription(version, java.util.Collections.nCopies(17, primary)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SourceVersion("unqualified", "ICEBERG", "1"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SourceVersion("lake.raw.a", "ICEBERG", "x".repeat(1025)))
                .isInstanceOf(IllegalArgumentException.class);
        return TrainingDatasetsResource.metadata(description);
    }

    @Test
    void requiresExactTypedRangeRequestAndPreservesProjectionOrder() throws Exception {
        var body = (com.fasterxml.jackson.databind.node.ObjectNode) JsonMapperFactory.create().readTree(BODY);
        var range = TrainingDatasetsResource.parseRange(body);
        assertThat(range.version()).isEqualTo(1);
        assertThat(range.columns()).containsExactly("label", "id");
        assertThat(range.start()).isZero();
        assertThat(range.stop()).isEqualTo(3);
        var missing = body.deepCopy();
        missing.remove("epoch");
        assertThatThrownBy(() -> TrainingDatasetsResource.parseRange(missing))
                .isInstanceOf(IllegalArgumentException.class);
        var coercion = body.deepCopy().put("start", "0");
        assertThatThrownBy(() -> TrainingDatasetsResource.parseRange(coercion))
                .isInstanceOf(IllegalArgumentException.class);
        var unknown = body.deepCopy().put("storageAuthority", "not-a-client-field");
        assertThatThrownBy(() -> TrainingDatasetsResource.parseRange(unknown))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
