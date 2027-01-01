package org.pangrova.server.coordinator.bootstrap;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.pangrova.connector.api.commit.CdcWriteTranscript;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.MetadataListRequest;
import org.pangrova.metastore.client.SelectedMetaScope;
import org.pangrova.metastore.client.StreamDefinitionClient;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.server.coordinator.http.endpoint.LiveReceiptRecovery;
import org.pangrova.streaming.api.checkpoint.StreamState;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Publish only after the original SQL host exited and Rust reopened its frozen position. */
public final class LiveStreamAppend {
    public static final boolean ENABLED = "--stream-append".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"));
    private static final Duration CALL = Duration.ofSeconds(5);
    private static final int RECORDS = 11;
    private static final long TIME = 1_800_000_000_000L;

    private LiveStreamAppend() {}

    public record Published(String execution, String fingerprint, String metadata) {}

    public static Published verify(LiveMetaQueryHost.Configuration setup, LiveStreamCheckpoint source,
            int coordinatorPort, String internalKey) throws Exception {
        write(source.endpoint());
        var receipts = new LiveReceiptRecovery(UUID.randomUUID().toString());
        try (var issuer = new SignedOidcIssuer()) {
            return LiveMetaQueryHost.withHost(LiveMetaQueryHost.READER, setup, receipts, coordinatorPort, internalKey,
                    List.of("worker-alpha"), issuer, (host, identity, authenticated) -> {
                        var runtime = host.metaRuntime();
                        var result = await().atMost(Duration.ofSeconds(90))
                                .pollInterval(Duration.ofMillis(500))
                                .until(() -> committed(runtime.metadataScope(), source), Optional::isPresent).orElseThrow();
                        // A catalog publication precedes the terminal query event and Worker retirement.
                        var owners = runtime.executionOwner(64);
                        await().atMost(Duration.ofSeconds(30)).until(() -> {
                            var state = owners.read(result.execution(), MetaCallDeadline.absoluteAfter(CALL));
                            assertThat(state.hasObservation()).isTrue();
                            assertThat(state.getObservation().hasOwner()).isTrue();
                            var owner = state.getObservation().getOwner();
                            if (!owner.getRetired()) return false;
                            assertThat(owner.getQueryTenant()).isEqualTo(source.scope().tenant());
                            var grant = owner.getAnchor();
                            assertThat(grant.getExecutionId()).isEqualTo(result.execution());
                            assertThat(grant.getOwnerId()).isEqualTo(identity.getCoordinatorId());
                            assertThat(grant.getOwnerIncarnation()).isEqualTo(identity.getIncarnation());
                            assertThat(grant.getFencingToken()).isPositive();
                            assertThat(owner.hasCoordinatorWork()).isTrue();
                            var work = owner.getCoordinatorWork();
                            assertThat(work.getExited()).isTrue();
                            assertThat(work.getToken()).isEqualTo(grant.getFencingToken());
                            assertThat(work.getIncarnationId()).isEqualTo(identity.getIncarnation());
                            return true;
                        });
                        assertThat(committed(runtime.metadataScope(), source)).contains(result);
                        return result;
                    });
        }
    }

    private static void write(String endpoint) throws Exception {
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", endpoint, "acks", "all",
                "enable.idempotence", true), new StringSerializer(), new StringSerializer())) {
            var pending = new ArrayList<Future<RecordMetadata>>();
            for (int index = 0; index < RECORDS; index++) {
                String value = "{\"op\":\"c\",\"after\":{\"id\":" + (4_294_967_296L + index)
                        + "},\"source\":{\"ts_ms\":" + (TIME + index) + "}}";
                pending.add(producer.send(new ProducerRecord<>("orders", 0, "order-" + index, value)));
            }
            for (int index = 0; index < RECORDS; index++) {
                assertThat(pending.get(index).get(30, TimeUnit.SECONDS).offset()).isEqualTo(index);
            }
        }
    }

    /** Recovery must preserve the original covered range, history fingerprint, frontier and physical table head. */
    public static void verifyRestored(SelectedMetaScope metadata, LiveStreamCheckpoint source, Published original)
            throws Exception {
        assertThat(committed(metadata, source)).contains(original);
        var end = MetaCallDeadline.absoluteAfter(CALL);
        var missing = metadata.readList(MetadataListRequest.streamDefinitions(StreamState.READ_SCHEMA,
                source.scope(), Optional.of("unrelated_changes")), end, MetaCallDeadline.start(end, CALL));
        assertThat(missing).isEmpty();
        System.out.println("PASS restored CDC original, offset, frontier and Iceberg head after publication restart");
    }

    private static Optional<Published> committed(SelectedMetaScope metadata, LiveStreamCheckpoint source)
            throws Exception {
        var deadline = MetaCallDeadline.absoluteAfter(CALL);
        var workflow = MetaCallDeadline.start(deadline, CALL);
        var scope = source.scope();
        var rows = metadata.readList(MetadataListRequest.streamDefinitions(StreamState.READ_SCHEMA,
                scope, Optional.of("order_changes")), deadline, workflow);
        assertThat(rows).hasSize(1);
        var row = rows.get(0);
        source.requireOriginal(row);
        if (row.progress().isEmpty()) return Optional.empty();
        var progress = row.progress().orElseThrow();
        assertThat(progress.getBlocked()).isFalse();
        assertThat(progress.hasFrontier()).isTrue();
        assertThat(MetaWireCodec.decodeInstant(progress.getFrontier())).isEqualTo(
                Instant.ofEpochMilli(TIME + RECORDS - 1).minusSeconds(3).minusNanos(12));
        assertThat(progress.getPointsCount()).isOne();
        var point = progress.getPoints(0);
        assertThat(point.getTopic()).isEqualTo("orders");
        assertThat(point.getPartition()).isZero();
        assertThat(point.getNext()).isEqualTo(RECORDS);
        var history = metadata.streamDefinitions().readCommits(scope, row, Optional.empty(), 0, deadline, workflow);
        assertThat(history.getTotal()).isOne();
        var receipt = history.getRows(0);
        assertThat(receipt.getOrdinal()).isOne();
        assertThat(receipt.hasEvent()).isFalse();
        assertThat(receipt.getApplied()).isEqualTo(progress.getAppliedRevision());
        assertThat(receipt.getFingerprint()).isEqualTo(progress.getCommitFingerprint());
        var fingerprint = HexFormat.of().formatHex(receipt.getFingerprint().toByteArray());
        var lookup = new MetaCdcHistory(scope, row, (through, before) ->
                metadata.streamDefinitions().readCommits(scope, row, through, before, deadline, workflow));
        var matched = lookup.committed(fingerprint);
        assertThat(matched.queryId()).isEqualTo(receipt.getQueryId());
        assertThat(matched.commitFingerprint()).isEqualTo(fingerprint);
        String wrong = (fingerprint.startsWith("0") ? "1" : "0") + fingerprint.substring(1);
        assertThatThrownBy(() -> lookup.committed(wrong))
                .isInstanceOf(SecurityException.class).hasMessage("No exact committed CDC receipt");
        var original = CdcWriteTranscript.decode(receipt.getTranscript().toByteArray(), fingerprint);
        assertThat(original.streamId()).isEqualTo(row.name());
        var fence = original.fence().orElseThrow();
        assertThat(fence.streamEpoch()).isEqualTo(row.epoch());
        assertThat(fence.maintenanceTerm()).isPositive();
        var physical = original.physicalSource().orElseThrow();
        var enrollment = row.enrollment().orElseThrow();
        assertThat(physical.provider()).isEqualTo(enrollment.getProvider());
        assertThat(physical.incarnation()).isEqualTo(enrollment.getIncarnation());
        assertThat(original.sourceEpoch()).isEqualTo("stream:" + row.checkpoint());
        assertThat(original.ranges()).hasSize(1);
        var interval = original.ranges().get(0);
        assertThat(interval.startOffset()).isZero();
        assertThat(interval.endOffset()).isEqualTo(RECORDS);
        var ranges = original.eventTimeEvidence().orElseThrow().ranges();
        assertThat(ranges).hasSize(1);
        var covered = ranges.get(0);
        assertThat(covered.range()).isEqualTo(interval);
        assertThat(covered.consumedRecords()).isEqualTo(RECORDS);
        assertThat(covered.controlRecords()).isZero();
        assertThat(covered.decodedEnvelopes()).isEqualTo(RECORDS);
        assertThat(covered.missingEventTimes()).isZero();
        assertThat(covered.earliest()).contains(Instant.ofEpochMilli(TIME));
        assertThat(covered.latest()).contains(Instant.ofEpochMilli(TIME + RECORDS - 1));
        return Optional.of(new Published(receipt.getQueryId(), fingerprint, location(metadata, scope, deadline, workflow)));
    }

    private static String location(SelectedMetaScope metadata, StreamDefinitionClient.Scope scope,
            Instant deadline, MetaCallDeadline workflow) {
        var response = metadata.managedIcebergCatalogAuthority().read(scope.tenant(), scope.principal(),
                "lake", "iceberg-inc", 1, new ManagedIcebergCatalogAuthorityClient.LoadTable("sales", "orders"),
                deadline, workflow);
        if (!(response instanceof ManagedIcebergCatalogAuthorityClient.Observation observation)) {
            throw new AssertionError("Published stream target is unavailable");
        }
        assertThat(observation.value().tables()).hasSize(1);
        var target = observation.value().tables().get(0);
        assertThat(target.headRevision()).isEqualTo(3);
        return target.metadataLocation();
    }
}
