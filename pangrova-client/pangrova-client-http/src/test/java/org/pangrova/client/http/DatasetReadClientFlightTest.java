package org.pangrova.client.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.exception.PangrovaServerException;
import org.pangrova.common.client.dataset.DatasetBlobWindow;
import org.pangrova.common.client.dataset.DatasetPage;
import org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint;
import org.pangrova.common.client.dataset.DatasetPhysicalRead;
import org.pangrova.transport.client.ResultSchemaIdentity;
import org.pangrova.common.client.dataset.DatasetRangeCheckpoint;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.enums.DatasetReadCapability;
import org.pangrova.common.enums.DatasetReadStrategy;
import org.pangrova.common.client.dataset.DatasetVersionStatus.SourceVersion;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.client.http.session.ConnectionPoolConfig;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.client.schema.ColumnDescriptor;
import org.pangrova.transport.client.security.ResultTransportSecurity;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Genuine local HTTPS and Arrow Flight protocol fixtures, not production Native admission. */
class DatasetReadClientFlightTest {
    private static final DatasetVersionId ID = new DatasetVersionId("lake", "training", "samples", 7);
    private static final String DIGEST = "a".repeat(64);
    private static final String TOKEN = "fixture-read-token";
    private static final List<String> COLUMNS = List.of("id", "payload");
    private static final long START = 100;
    private static final long STOP = 103;
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @TempDir static Path certificates;
    private static TestTlsAuthority authority;
    private static TestTlsAuthority.Identity identity;
    private static Path trustStore;

    @BeforeAll
    static void createAuthority() throws Exception {
        authority = new TestTlsAuthority(certificates);
        identity = authority.issue("dataset-read", "localhost", false);
        trustStore = certificates.resolve("dataset-read.jks");
        TestHttpsEndpoint.writeTrustStore(trustStore, authority.root(), "fixture-password".toCharArray());
    }

    @AfterAll
    static void closeAuthority() throws Exception {
        if (authority != null) {
            authority.close();
        }
    }

    @Test
    void publicBlobWindowUsesAuthenticatedVersionRouteAndReturnsOriginalBytes() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(true)) {
            var version = rest.trainingDatasets().versionStatus(ID);
            assertThat(version.sourceVersions()).hasSize(1);
            assertThat(version.physicalRead()).isNotNull();
            var cell = rest.trainingDatasets().readBlobWindow(version, new DatasetBlobWindow("payload", 9, 1, 2),
                    TIMEOUT);
            assertThat(cell.sourceManifestSha256()).isEqualTo("b".repeat(64));
            assertThat(cell.sizeBytes()).isEqualTo(3);
            assertThat(cell.bytes().orElseThrow()).containsExactly(11, 22);
            assertThat(fixture.alternateDatasetOrStatus).hasValue(0);
        }
    }

    @Test
    void retainedBlobFlightDeliversOneBinaryRowAndDistinguishesNullEmptyAndEof() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(true)) {
            var datasets = rest.trainingDatasets();
            var version = datasets.versionStatus(ID);
            var bytes = datasets.readBlobWindowFlight(version, new DatasetBlobWindow("payload", 9, 1, 2), TIMEOUT);
            assertThat(bytes.sourceManifestSha256()).isEqualTo("b".repeat(64));
            assertThat(bytes.sizeBytes()).isEqualTo(3);
            assertThat(bytes.data()).containsExactly(11, 22);
            bytes.data()[0] = 99;
            assertThat(bytes.data()).containsExactly(11, 22);
            var nil = datasets.readBlobWindowFlight(version, new DatasetBlobWindow("payload", 10, 0, 0), TIMEOUT);
            assertThat(nil.sizeBytes()).isNull();
            assertThat(nil.data()).isNull();
            var empty = datasets.readBlobWindowFlight(version, new DatasetBlobWindow("payload", 11, 0, 0), TIMEOUT);
            assertThat(empty.sizeBytes()).isZero();
            assertThat(empty.data()).isEmpty();
            var eof = datasets.readBlobWindowFlight(version, new DatasetBlobWindow("payload", 9, 3, 0), TIMEOUT);
            assertThat(eof.sizeBytes()).isEqualTo(3);
            assertThat(eof.data()).isEmpty();
            assertThatThrownBy(() -> datasets.openBlobFlight(version,
                    new DatasetBlobWindow("payload", 12, 0, 0), TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("ROW_MISSING"));
            assertThat(fixture.flightCalls).hasValue(4);
            assertThat(fixture.closeCalls).hasValue(4);
            assertThat(fixture.alternateDatasetOrStatus).hasValue(0);
        }
    }

    @Test
    void detachedBlobWaitsForExactPhysicalDrainAfterAcceptedClose() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(true)) {
            fixture.drainMode = "delayed";
            var datasets = rest.trainingDatasets();
            var cell = datasets.readBlobWindowFlight(datasets.versionStatus(ID),
                    new DatasetBlobWindow("payload", 9, 1, 2), TIMEOUT);
            assertThat(cell.data()).containsExactly(11, 22);
            assertThat(fixture.drainCalls).hasValue(2);
            assertThat(fixture.statusCalls).hasValue(3);
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(fixture.flightCalls).hasValue(1);
            assertThat(fixture.openRequests).hasSize(1);
            assertThat(fixture.alternateDatasetOrStatus).hasValue(0);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"unknown", "different", "failed", "never"})
    void detachedBlobRefusesUnknownChangedFailedOrUnfinishedDrain(String mode) throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(true)) {
            fixture.drainMode = mode;
            var datasets = rest.trainingDatasets();
            var version = datasets.versionStatus(ID);
            assertThatThrownBy(() -> datasets.readBlobWindowFlight(version,
                    new DatasetBlobWindow("payload", 9, 1, 2),
                    mode.equals("never") ? Duration.ofSeconds(3) : TIMEOUT))
                    .isInstanceOf(PangrovaClientException.class);
            assertThat(fixture.drainCalls.get()).isPositive();
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(fixture.flightCalls).hasValue(1);
            assertThat(fixture.openRequests).hasSize(1);
            assertThat(fixture.alternateDatasetOrStatus).hasValue(0);
        }
    }

    @Test
    void rejectsIncompleteOrMismatchedBlobFlightResultsWithoutFallingBackToRest() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(true)) {
            var datasets = rest.trainingDatasets();
            var version = datasets.versionStatus(ID);
            for (long rowId : List.of(13L, 14L, 15L)) {
                assertThatThrownBy(() -> datasets.readBlobWindowFlight(version,
                        new DatasetBlobWindow("payload", rowId, 1, 2), TIMEOUT))
                        .isInstanceOf(org.pangrova.common.client.exception.PangrovaProtocolException.class);
            }
            assertThat(fixture.flightCalls).hasValue(3);
            assertThat(fixture.closeCalls).hasValue(3);
            assertThat(fixture.alternateDatasetOrStatus).hasValue(0);
        }
    }

    @Test
    void openingBlobFlightRejectsANoncanonicalSchemaAndClosesTheOriginalRead() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(true)) {
            var datasets = rest.trainingDatasets();
            var version = datasets.versionStatus(ID);
            assertThatThrownBy(() -> {
                try (var ignored = datasets.openBlobFlight(version,
                        new DatasetBlobWindow("payload", 16, 1, 2), TIMEOUT)) {
                    // An incompatible schema must not produce an open cursor.
                }
            }).isInstanceOf(org.pangrova.common.client.exception.PangrovaProtocolException.class)
                    .hasMessageContaining("Invalid retained Blob Flight binary schema");
            assertThat(fixture.flightCalls).hasValue(1);
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(fixture.alternateDatasetOrStatus).hasValue(0);
        }
    }

    @Test
    void abortingARealBlobFlightStreamDoesNotReportSuccessfulCompletion() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.holdOpen = true;
            var datasets = rest.trainingDatasets();
            var cursor = datasets.openBlobFlight(datasets.versionStatus(ID),
                    new DatasetBlobWindow("payload", 9, 1, 2), TIMEOUT);
            try (cursor) {
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.completion()).isEmpty();
            }
            assertThat(fixture.cancelled.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(fixture.statusCalls).hasValue(0);
            assertThat(cursor.completion()).isEmpty();
        }
    }

    @Test
    void exactRangeWithholdsFinalRowUntilEofAndLiveFinishedAtOriginalOrigin() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(true)) {
            fixture.interimStatus = true;
            var request = range();
            try (var cursor = rest.trainingDatasets().openRange(request, TIMEOUT)) {
                assertThat(cursor.range()).contains(request);
                assertThat(cursor.versionStatus()).isEqualTo(request.versionStatus());
                assertThat(cursor.columns()).extracting(ColumnDescriptor::name).containsExactlyElementsOf(COLUMNS);
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.value(0)).isEqualTo(41L);
                assertThat((byte[]) cursor.value(1)).containsExactly(1);
                // The unrelated ordinary metadata request advances the client's preferred origin.
                assertThat(rest.listCatalogs()).containsExactly("alternate-catalog");
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.value(0)).isEqualTo(42L);
                assertThat(cursor.value(1)).isNull();
                assertThat(cursor.completion()).isEmpty();
                assertThat(fixture.closeCalls).hasValue(0);
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.value(0)).isEqualTo(43L);
                assertThat((byte[]) cursor.value(1)).containsExactly(3);
                assertThat(cursor.completion()).get().satisfies(completion -> {
                    assertThat(completion.readId()).isEqualTo(cursor.readId());
                    assertThat(completion.liveVersion()).isEqualTo(2);
                    assertThat(completion.drained()).isFalse();
                });
                assertThat(cursor.next()).isFalse();
            }
            assertThat(fixture.openRequests).containsExactly(expectedRange(request));
            assertThat(fixture.statusCalls).hasValue(2);
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(fixture.flightCalls).hasValue(1);
            assertThat(fixture.alternateMetadata).hasValue(1);
            assertThat(fixture.alternateDatasetOrStatus).hasValue(0);
            assertThat(fixture.active.get()).isNull();
        }
    }

    @Test
    void exactRangeExportsNativeArrowIpcAndRetiresOriginalReadBeforeReturn() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            var request = range();
            var bytes = new ByteArrayOutputStream();
            try (var output = Channels.newChannel(bytes)) {
                assertThat(rest.trainingDatasets().exportRangeArrowIpc(request, output, TIMEOUT)).isEqualTo(3);
                assertThat(output.isOpen()).isTrue();
                assertThat(fixture.active.get()).isNull();
                assertThat(fixture.statusCalls).hasValue(1);
                assertThat(fixture.closeCalls).hasValue(1);
            }
            DatasetReadFlightTestData.assertIpcPayload(bytes.toByteArray(), 1, COLUMNS);
            assertThat(fixture.openRequests).containsExactly(expectedRange(request));
            assertThat(fixture.flightCalls).hasValue(1);
        }
    }

    @Test
    void retainedSnapshotExportsNativeArrowIpcWithOnlyObservedRows() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            var published = status(DatasetReadStrategy.SNAPSHOT, Instant.now().plusSeconds(60));
            var bytes = new ByteArrayOutputStream();
            try (var output = Channels.newChannel(bytes)) {
                assertThat(rest.trainingDatasets().exportSnapshotArrowIpc(published, output, TIMEOUT)).isEqualTo(3);
                assertThat(output.isOpen()).isTrue();
                assertThat(fixture.active.get()).isNull();
                assertThat(fixture.statusCalls).hasValue(1);
                assertThat(fixture.closeCalls).hasValue(1);
            }
            assertThat(published.rowCount()).isNull();
            DatasetReadFlightTestData.assertIpcPayload(bytes.toByteArray(), 1, COLUMNS);
            assertThat(fixture.openPaths).containsExactly(
                    "/v1/training-datasets/lake/training/samples/versions/7/open-snapshot");
            assertThat(fixture.flightCalls).hasValue(1);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void logicalRangeStreamsTwoActualFlightPagesInImmutableOrdinalOrder(boolean dictionaryPages) throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.dictionaryPages = dictionaryPages;
            var request = logicalRange();
            try (var cursor = rest.trainingDatasets().openLogicalRange(request, TIMEOUT)) {
                assertThat(cursor.range()).isEqualTo(request);
                assertThat(cursor.columns()).extracting(ColumnDescriptor::name).containsExactlyElementsOf(COLUMNS);
                assertThat(fixture.plannedRequests).hasSize(1);
                var ordinals = new ArrayList<Long>();
                var values = new ArrayList<Long>();
                var schema = cursor.schemaIdentity();
                assertThat(schema).isNotNull();
                while (cursor.next()) {
                    ordinals.add(cursor.ordinal());
                    values.add((Long) cursor.value(0));
                    assertThat(cursor.schemaIdentity()).isSameAs(schema);
                    int number = Math.toIntExact((cursor.ordinal() - START) % 3);
                    if (number == 1) assertThat(cursor.value(1)).isNull();
                    else assertThat((byte[]) cursor.value(1)).containsExactly((byte) (number + 1));
                }
                assertThat(ordinals).containsExactly(100L, 101L, 102L, 103L, 104L, 105L);
                assertThat(values).containsExactly(41L, 42L, 43L, 41L, 42L, 43L);
                assertThat(cursor.complete()).isTrue();
                assertThat(cursor.next()).isFalse();
            }
            var remainder = new DatasetRangeRequest(request.versionStatus(), STOP, request.stop(), COLUMNS);
            assertThat(fixture.plannedRequests).containsExactly(expectedRange(request), expectedRange(remainder));
            assertThat(fixture.openRequests).containsExactly(expectedRange(
                    new DatasetRangeRequest(request.versionStatus(), START, STOP, COLUMNS)), expectedRange(remainder));
            assertThat(fixture.flightCalls).hasValue(2);
            assertThat(fixture.statusCalls).hasValue(2);
            assertThat(fixture.closeCalls).hasValue(2);
            assertThat(fixture.overlapCalls).hasValue(0);
            assertThat(fixture.active.get()).isNull();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void logicalRangeExportsOneNativeArrowIpcAcrossExactPageClose(boolean dictionaryPages) throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.dictionaryPages = dictionaryPages;
            var request = logicalRange();
            var checkpoint = DatasetRangeCheckpoint.begin(request);
            var bytes = new ByteArrayOutputStream();
            try (var output = Channels.newChannel(bytes)) {
                assertThat(rest.trainingDatasets().exportLogicalRangeArrowIpc(request, output, TIMEOUT)).isEqualTo(6);
                assertThat(output.isOpen()).isTrue();
            }
            if (dictionaryPages) {
                DatasetReadFlightTestData.assertDictionaryIpcPayload(bytes.toByteArray(), 2, COLUMNS);
            } else {
                DatasetReadFlightTestData.assertIpcPayload(bytes.toByteArray(), 2, COLUMNS);
            }
            var remainder = new DatasetRangeRequest(request.versionStatus(), STOP, request.stop(), COLUMNS);
            assertThat(fixture.plannedRequests).containsExactly(expectedRange(request), expectedRange(remainder));
            assertThat(fixture.flightCalls).hasValue(2);
            assertThat(fixture.statusCalls).hasValue(2);
            assertThat(fixture.closeCalls).hasValue(2);
            assertThat(fixture.overlapCalls).hasValue(0);
            assertThat(fixture.active.get()).isNull();
            assertThat(checkpoint.nextPosition()).isEqualTo(START);
        }
    }

    @Test
    void confirmedApplicationCheckpointReopensOnlyRemainingActualFlightRows() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            var request = logicalRange();
            var checkpoint = DatasetRangeCheckpoint.begin(request);
            try (var cursor = rest.trainingDatasets().openLogicalRange(request, TIMEOUT)) {
                for (long ordinal = START; ordinal < STOP; ordinal++) {
                    assertThat(cursor.next()).isTrue();
                    assertThat(cursor.ordinal()).isEqualTo(ordinal);
                    assertThat(cursor.value(0)).isEqualTo(41L + ordinal - START);
                    checkpoint = checkpoint.advance(ordinal, ordinal + 1);
                }
            }
            assertThat(fixture.plannedRequests).hasSize(1);
            assertThat(fixture.closeCalls).hasValue(1);
            Path persisted = Files.createTempFile(certificates, "dataset-checkpoint", ".json");
            Files.writeString(persisted, DatasetRangeCheckpointCodec.encode(checkpoint));

            var restored = DatasetRangeCheckpointCodec.decode(Files.readString(persisted), request);
            var remainder = restored.remainingRequest(request).orElseThrow();
            var ordinals = new ArrayList<Long>();
            var values = new ArrayList<Long>();
            try (var cursor = rest.trainingDatasets().openLogicalRange(remainder, TIMEOUT)) {
                while (cursor.next()) {
                    ordinals.add(cursor.ordinal());
                    values.add((Long) cursor.value(0));
                    restored = restored.advance(cursor.ordinal(), cursor.ordinal() + 1);
                }
            }
            assertThat(restored.complete()).isTrue();
            assertThat(ordinals).containsExactly(103L, 104L, 105L);
            assertThat(values).containsExactly(41L, 42L, 43L);
            assertThat(fixture.plannedRequests).containsExactly(expectedRange(request), expectedRange(remainder));
            assertThat(fixture.openRequests).hasSize(2);
            assertThat(fixture.closeCalls).hasValue(2);
            assertThat(fixture.flightCalls).hasValue(2);
            assertThat(fixture.overlapCalls).hasValue(0);
            assertThat(fixture.active.get()).isNull();
        }
    }

    @Test
    void logicalRangeEarlyConsumerCloseDoesNotPlanLaterPages() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            var request = logicalRange();
            try (var cursor = rest.trainingDatasets().openLogicalRange(request, TIMEOUT)) {
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.ordinal()).isEqualTo(START);
                assertThat(cursor.value(0)).isEqualTo(41L);
                assertThat(cursor.complete()).isFalse();
            }
            assertThat(fixture.plannedRequests).containsExactly(expectedRange(request));
            assertThat(fixture.openRequests).hasSize(1);
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(fixture.flightCalls).hasValue(1);
            assertThat(fixture.active.get()).isNull();
        }
    }

    @Test
    void secondPageUsesActualSingleSlotOnlyAfterAcceptedClose() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            for (int page = 0; page < 2; page++) {
                try (var cursor = rest.trainingDatasets().openRange(range(), TIMEOUT)) {
                    var values = new ArrayList<Long>();
                    while (cursor.next()) {
                        values.add((Long) cursor.value(0));
                    }
                    assertThat(values).containsExactly(41L, 42L, 43L);
                    assertThat(cursor.completion()).isPresent();
                }
                assertThat(fixture.active.get()).isNull();
            }
            assertThat(fixture.openRequests).hasSize(2);
            assertThat(fixture.closeCalls).hasValue(2);
            assertThat(fixture.flightCalls).hasValue(2);
            assertThat(fixture.overlapCalls).hasValue(0);
        }
    }

    @Test
    void shortExtraOrUnsuccessfulTerminalCannotExposeUnverifiedFinalRow() throws Exception {
        for (int actualRows : List.of(2, 4, 3)) {
            try (var fixture = new Fixture(actualRows); var rest = fixture.client(false)) {
                fixture.terminalFailure = actualRows == 3;
                try (var cursor = rest.trainingDatasets().openRange(range(), TIMEOUT)) {
                    assertThat(cursor.next()).isTrue();
                    assertThat(cursor.value(0)).isEqualTo(41L);
                    assertThat(cursor.next()).isTrue();
                    assertThat(cursor.value(0)).isEqualTo(42L);
                    String expected = fixture.terminalFailure ? "DATASET_READ_FAILED" : "DATASET_READ_CARDINALITY_MISMATCH";
                    assertThatThrownBy(cursor::next).isInstanceOf(PangrovaClientException.class)
                            .satisfies(error -> assertThat(((PangrovaClientException) error).errorCode()).isEqualTo(expected));
                    assertThat(cursor.completion()).isEmpty();
                }
                assertThat(fixture.closeCalls).hasValue(1);
                assertThat(fixture.active.get()).isNull();
                assertThat(fixture.statusCalls).hasValue(fixture.terminalFailure ? 1 : 0);
            }
        }
    }

    @Test
    void ordinarySnapshotHasNoRangeOrCountAndHandlesEmptyAndNonemptyActualFlight() throws Exception {
        for (int rows : List.of(0, 3)) {
            try (var fixture = new Fixture(rows); var rest = fixture.client(false)) {
                var selected = status(DatasetReadStrategy.SNAPSHOT, Instant.now().plusSeconds(60));
                try (var cursor = rest.trainingDatasets().openSnapshot(selected, TIMEOUT)) {
                    assertThat(cursor.range()).isEmpty();
                    assertThat(cursor.versionStatus()).isEqualTo(selected);
                    int count = 0;
                    while (cursor.next()) {
                        assertThat(cursor.value(0)).isEqualTo(41L + count++);
                    }
                    assertThat(count).isEqualTo(rows);
                    assertThat(cursor.completion()).isPresent();
                }
                assertThat(fixture.openRequests).containsExactly(JsonMapperFactory.reader().readTree(
                        "{\"manifestSha256\":\"" + DIGEST + "\"}"));
                assertThat(fixture.openPaths).containsExactly(
                        "/v1/training-datasets/lake/training/samples/versions/7/open-snapshot");
                assertThat(fixture.statusCalls).hasValue(1);
                assertThat(fixture.closeCalls).hasValue(1);
            }
        }
    }

    @Test
    void qualifiedPhysicalMemberStreamsActualFlightIntoCallerDraftBeforeReturningCandidate() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.physicalPages = true;
            var selected = physicalStatus();
            var datasets = rest.trainingDatasets();
            var page = datasets.physicalMembers(selected, null, 8, TIMEOUT);
            assertThat(page.members()).hasSize(1);
            assertThat(page.next()).isEmpty();
            var start = page.members().get(0);
            assertThat(DatasetPhysicalCheckpoint.fromToken(start.token())).isEqualTo(start);
            assertThat(start.confirmedPosition()).isEqualTo(-1);
            assertThat(fixture.flightCalls).hasValue(0);
            var draft = new ArrayList<Object[]>();
            var candidate = datasets.readPhysicalPage(selected, start, COLUMNS, 64,
                    new DatasetClient.PhysicalPageDraft() {
                        @Override
                        public void schema(List<ColumnDescriptor> projection, ResultSchemaIdentity schemaIdentity) {
                            assertThat(projection.stream().map(ColumnDescriptor::name).toList()).isEqualTo(COLUMNS);
                            assertThat(schemaIdentity).isNotNull();
                        }

                        @Override
                        public void append(Object[] projectedRow) {
                            draft.add(projectedRow.clone());
                        }
                    }, TIMEOUT);
            assertThat(draft).hasSize(3);
            assertThat(draft.get(0)).containsExactly(41L, new byte[]{1});
            assertThat(draft.get(1)).containsExactly(42L, null);
            assertThat(candidate.checkpoint().confirmedPosition()).isEqualTo(8);
            assertThat(candidate.checkpoint().exhausted()).isTrue();
            assertThat(candidate.rowCount()).isEqualTo(3);
            assertThat(fixture.openPaths).containsExactly(
                    "/v1/training-datasets/lake/training/samples/versions/7/physical-page");
            assertThat(fixture.statusCalls).hasValue(1);
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(start.confirmedPosition()).isEqualTo(-1);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 4})
    void physicalDraftReopensTheExactCheckpointAndConfirmsExhaustionOnlyAtEof(int rows) throws Exception {
        try (var fixture = new Fixture(rows); var rest = fixture.client(false)) {
            fixture.physicalPages = true;
            var selected = physicalStatus();
            var datasets = rest.trainingDatasets();
            var start = datasets.physicalMembers(selected, null, 8, TIMEOUT).members().get(0);
            var draft = new PhysicalDraft();
            var first = datasets.readPhysicalPage(selected, start, COLUMNS, 2, draft, TIMEOUT);
            assertThat(first.rowCount()).isEqualTo(2);
            assertThat(first.checkpoint().confirmedPosition()).isEqualTo(5);
            assertThat(first.checkpoint().exhausted()).isFalse();
            assertThat(fixture.active.get()).isNull();
            assertThat(fixture.closeCalls).hasValue(1);

            // The caller persists only after the draft and the successful close are confirmed.
            var reopened = DatasetPhysicalCheckpoint.fromToken(first.checkpoint().token());
            var second = datasets.readPhysicalPage(selected, reopened, COLUMNS, 2, draft, TIMEOUT);
            assertThat(second.rowCount()).isEqualTo(rows - 2);
            assertThat(second.checkpoint().confirmedPosition()).isEqualTo(Fixture.physicalPosition(rows - 1));
            assertThat(second.checkpoint().exhausted()).isEqualTo(rows == 3);
            assertThat(fixture.active.get()).isNull();
            assertThat(fixture.closeCalls).hasValue(2);

            if (rows == 4) {
                var end = datasets.readPhysicalPage(selected, second.checkpoint(), COLUMNS, 2, draft, TIMEOUT);
                assertThat(end.rowCount()).isZero();
                assertThat(end.checkpoint().confirmedPosition()).isEqualTo(second.checkpoint().confirmedPosition());
                assertThat(end.checkpoint().exhausted()).isTrue();
                assertThat(fixture.openRequests.get(2).path("checkpointToken").asText())
                        .isEqualTo(second.checkpoint().token());
            }
            assertThat(draft.ids).containsExactlyElementsOf(
                    java.util.stream.LongStream.range(41, 41L + rows).boxed().toList());
            assertThat(fixture.openRequests.get(1).path("checkpointToken").asText()).isEqualTo(reopened.token());
            assertThat(fixture.active.get()).isNull();
            assertThat(fixture.overlapCalls).hasValue(0);
            assertThat(fixture.flightCalls).hasValue(rows - 1);
            assertThat(fixture.statusCalls).hasValue(rows - 1);
            assertThat(fixture.closeCalls).hasValue(rows - 1);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"different-stream", "resultless"})
    void terminalStatusForAnotherResultCannotConfirmPhysicalCheckpoint(String mode) throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.physicalPages = true;
            fixture.interimStatus = true;
            fixture.terminalStreamMode = mode;
            var selected = physicalStatus();
            var datasets = rest.trainingDatasets();
            var start = datasets.physicalMembers(selected, null, 8, TIMEOUT).members().get(0);
            var draft = new PhysicalDraft();
            assertThatThrownBy(() -> datasets.readPhysicalPage(selected, start, COLUMNS, 2, draft, TIMEOUT))
                    .isInstanceOf(PangrovaProtocolException.class)
                    .hasMessageContaining("completion differs from its admitted Flight result");
            // Real rows reached the caller-owned draft, but no candidate was returned for that draft.
            assertThat(draft.ids).containsExactly(41L, 42L);
            assertThat(start.confirmedPosition()).isEqualTo(-1);
            assertThat(fixture.flightCalls).hasValue(1);
            assertThat(fixture.statusCalls).hasValue(2);
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(fixture.active.get()).isNull();
        }
    }

    private static final class PhysicalDraft implements DatasetClient.PhysicalPageDraft {
        private final List<Long> ids = new ArrayList<>();

        @Override
        public void schema(List<ColumnDescriptor> projection, ResultSchemaIdentity resultSchema) {
            assertThat(projection.stream().map(ColumnDescriptor::name).toList()).isEqualTo(COLUMNS);
            assertThat(resultSchema).isNotNull();
        }

        @Override
        public void append(Object[] projectedRow) {
            ids.add((Long) projectedRow[0]);
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.NullSource
    @ValueSource(strings = {"1", "02"})
    void physicalDraftRequiresTheOriginalFlightOrdinals(String payloadOrdinal) throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.physicalPages = true;
            fixture.physicalPayloadOrdinal = payloadOrdinal;
            var selected = physicalStatus();
            var datasets = rest.trainingDatasets();
            var start = datasets.physicalMembers(selected, null, 8, TIMEOUT).members().get(0);
            var draft = new PhysicalDraft();
            assertThatThrownBy(() -> datasets.readPhysicalPage(selected, start, COLUMNS, 2, draft, TIMEOUT))
                    .isInstanceOf(PangrovaClientException.class).hasMessageContaining("invalid transport ordinals");
            assertThat(draft.ids).isEmpty();
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(start.confirmedPosition()).isEqualTo(-1);
        }
    }

    @Test
    void physicalIpcRetainsPayloadAndNullsWithoutExposingTheLocatorAndConfirmsTheEmptyTail() throws Exception {
        try (var fixture = new Fixture(2); var rest = fixture.client(false)) {
            fixture.physicalPages = true;
            var status = physicalStatus();
            var datasets = rest.trainingDatasets();
            var start = datasets.physicalMembers(status, null, 1, TIMEOUT).members().get(0);
            var data = new ByteArrayOutputStream();
            var page = datasets.exportPhysicalPageArrowIpc(status, start, COLUMNS, 2,
                    Channels.newChannel(data), TIMEOUT);
            assertThat(page.rowCount()).isEqualTo(2);
            assertThat(page.checkpoint().confirmedPosition()).isEqualTo(5);
            assertThat(page.checkpoint().exhausted()).isFalse();
            try (var allocator = new RootAllocator(4L * 1024 * 1024);
                 var ipc = new ArrowStreamReader(new ByteArrayInputStream(data.toByteArray()), allocator)) {
                var root = ipc.getVectorSchemaRoot();
                assertThat(root.getSchema().getFields()).extracting(org.apache.arrow.vector.types.pojo.Field::getName)
                        .isEqualTo(COLUMNS);
                assertThat(root.getSchema().getFields()).allSatisfy(field ->
                        assertThat(field.getMetadata()).doesNotContainKey("pangrova:result:ordinal"));
                assertThat(ipc.loadNextBatch()).isTrue();
                assertThat(root.getRowCount()).isEqualTo(2);
                assertThat(((BigIntVector) root.getVector(0)).get(0)).isEqualTo(41L);
                assertThat(((VarBinaryVector) root.getVector(1)).get(0)).containsExactly((byte) 1);
                assertThat(root.getVector(1).isNull(1)).isTrue();
                assertThat(ipc.loadNextBatch()).isFalse();
            }
            var tail = new ByteArrayOutputStream();
            var end = datasets.exportPhysicalPageArrowIpc(status, page.checkpoint(), COLUMNS, 2,
                    Channels.newChannel(tail), TIMEOUT);
            assertThat(end.rowCount()).isZero();
            assertThat(end.checkpoint().confirmedPosition()).isEqualTo(5);
            assertThat(end.checkpoint().exhausted()).isTrue();
            try (var allocator = new RootAllocator(4L * 1024 * 1024);
                 var ipc = new ArrowStreamReader(new ByteArrayInputStream(tail.toByteArray()), allocator)) {
                assertThat(ipc.getVectorSchemaRoot().getFieldVectors()).hasSize(2);
                assertThat(ipc.loadNextBatch()).isFalse();
            }
            assertThat(fixture.flightCalls).hasValue(2);
            assertThat(fixture.statusCalls).hasValue(2);
            assertThat(fixture.closeCalls).hasValue(2);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ordinal", "position", "close"})
    void failedPhysicalIpcCannotAdvanceAnApplicationCheckpoint(String mode) throws Exception {
        try (var fixture = new Fixture(2); var rest = fixture.client(false)) {
            fixture.physicalPages = true;
            fixture.repeatPosition = mode.equals("position");
            fixture.closeFailure = mode.equals("close");
            if (mode.equals("ordinal")) fixture.physicalPayloadOrdinal = "0";
            var status = physicalStatus();
            var datasets = rest.trainingDatasets();
            var start = datasets.physicalMembers(status, null, 1, TIMEOUT).members().get(0);
            var data = new ByteArrayOutputStream();
            assertThatThrownBy(() -> datasets.exportPhysicalPageArrowIpc(status, start, COLUMNS, 2,
                    Channels.newChannel(data), TIMEOUT)).isInstanceOf(RuntimeException.class);
            assertThat(start.confirmedPosition()).isEqualTo(-1);
            assertThat(fixture.flightCalls).hasValue(1);
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(fixture.statusCalls).hasValue(mode.equals("close") ? 1 : 0);
        }
    }

    @Test
    void orderedIpcConsumesDifferentBatchSizesBeforeFlightReusesEachBuffer() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.physicalPages = true;
            fixture.splitPhysical = true;
            var selected = physicalStatus();
            var datasets = rest.trainingDatasets();
            var start = datasets.physicalMembers(selected, null, 1, TIMEOUT).members().get(0);
            var data = new ByteArrayOutputStream();
            var page = datasets.exportPhysicalPageArrowIpc(selected, start, COLUMNS, 4,
                    Channels.newChannel(data), TIMEOUT);
            assertThat(page.rowCount()).isEqualTo(3);
            assertThat(page.checkpoint().confirmedPosition()).isEqualTo(8);
            assertThat(page.checkpoint().exhausted()).isTrue();
            try (var allocator = new RootAllocator(4L * 1024 * 1024);
                 var ipc = new ArrowStreamReader(new ByteArrayInputStream(data.toByteArray()), allocator)) {
                var root = ipc.getVectorSchemaRoot();
                assertThat(ipc.loadNextBatch()).isTrue();
                assertThat(root.getRowCount()).isEqualTo(2);
                assertThat(root.getVector(1).isNull(1)).isTrue();
                assertThat(ipc.loadNextBatch()).isTrue();
                assertThat(root.getRowCount()).isEqualTo(1);
                assertThat(((BigIntVector) root.getVector(0)).get(0)).isEqualTo(43L);
                assertThat(((VarBinaryVector) root.getVector(1)).get(0)).containsExactly((byte) 3);
                assertThat(ipc.loadNextBatch()).isFalse();
            }
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(fixture.active.get()).isNull();
        }
    }

    @Test
    void physicalIpcFailureCancelsFlightAndReleasesTheOriginalOwner() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.physicalPages = true;
            fixture.holdOpen = true;
            var selected = physicalStatus();
            var datasets = rest.trainingDatasets();
            var start = datasets.physicalMembers(selected, null, 1, TIMEOUT).members().get(0);
            var output = Channels.newChannel(new java.io.OutputStream() {
                @Override public void write(int value) throws IOException {
                    throw new IOException("draft refused");
                }
            });
            assertThatThrownBy(() -> datasets.exportPhysicalPageArrowIpc(selected, start, COLUMNS, 2, output, TIMEOUT))
                    .isInstanceOf(IOException.class);
            assertThat(output.isOpen()).isTrue();
            assertThat(start.confirmedPosition()).isEqualTo(-1);
            assertThat(fixture.cancelled.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(fixture.statusCalls).hasValue(0);
            assertThat(fixture.active.get()).isNull();
            output.close();
        }
    }

    private static DatasetVersionStatus physicalStatus() {
        return new DatasetVersionStatus(ID, DatasetVersionState.PUBLISHED, DatasetReadStrategy.SNAPSHOT,
                DatasetReadCapability.SNAPSHOT_SQL, DIGEST, DIGEST, COLUMNS, null, null, null,
                Instant.now().plusSeconds(60).toEpochMilli(), null, null,
                List.of(new SourceVersion("lake.raw.samples", "ICEBERG", "1"),
                        new SourceVersion("media.raw.samples", "LANCE", "7")),
                new DatasetPhysicalRead(DatasetPhysicalRead.CONTRACT_VERSION, null, 64));
    }

    @Test
    void interruptedPhysicalDraftClosesItsExactFlightReadAndPreservesCommittedCheckpoint() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.physicalPages = true;
            var selected = physicalStatus();
            var datasets = rest.trainingDatasets();
            var start = datasets.physicalMembers(selected, null, 8, TIMEOUT).members().get(0);
            var confirmed = datasets.readPhysicalPage(selected, start, COLUMNS, 1, new PhysicalDraft(),
                    TIMEOUT).checkpoint();
            String frozen = confirmed.token();
            var outcome = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            var preserved = new java.util.concurrent.atomic.AtomicBoolean();
            var drafts = new AtomicInteger();

            fixture.holdOpen = true;
            var consumer = new Thread(() -> {
                try {
                    datasets.readPhysicalPage(selected, confirmed, COLUMNS, 2,
                            new DatasetClient.PhysicalPageDraft() {
                                @Override public void schema(List<ColumnDescriptor> projection,
                                        ResultSchemaIdentity schemaIdentity) {}

                                @Override public void append(Object[] projectedRow) {
                                    assertThat(projectedRow[0]).isEqualTo(42L);
                                    drafts.incrementAndGet();
                                    Thread.currentThread().interrupt();
                                }
                            }, TIMEOUT);
                } catch (Throwable failure) {
                    outcome.set(failure);
                } finally {
                    preserved.set(Thread.currentThread().isInterrupted());
                }
            });
            consumer.start();
            consumer.join(TIMEOUT.toMillis());
            assertThat(consumer.isAlive()).isFalse();
            assertThat(outcome.get()).isInstanceOf(PangrovaClientException.class)
                    .hasMessageContaining("interrupted");
            assertThat(preserved.get()).isTrue();
            assertThat(drafts).hasValue(1);
            assertThat(confirmed.token()).isEqualTo(frozen);
            assertThat(fixture.cancelled.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(fixture.statusCalls).hasValue(1);
            assertThat(fixture.closeCalls).hasValue(2);
            assertThat(fixture.active.get()).isNull();

            fixture.holdOpen = false;
            var restarted = new PhysicalDraft();
            var next = datasets.readPhysicalPage(selected, DatasetPhysicalCheckpoint.fromToken(frozen), COLUMNS, 3,
                    restarted, TIMEOUT);
            assertThat(restarted.ids).containsExactly(42L, 43L);
            assertThat(next.checkpoint().confirmedPosition()).isEqualTo(8);
            assertThat(next.checkpoint().exhausted()).isTrue();
            assertThat(fixture.openRequests.get(1).path("checkpointToken").asText()).isEqualTo(frozen);
            assertThat(fixture.openRequests.get(2).path("checkpointToken").asText()).isEqualTo(frozen);
            assertThat(fixture.closeCalls).hasValue(3);
        }
    }

    @Test
    void earlyCloseCancelsActualStreamThenSendsOnlyOneExactClose() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.holdOpen = true;
            var cursor = rest.trainingDatasets().openRange(range(), TIMEOUT);
            try (cursor) {
                assertThat(cursor.next()).isTrue();
            }
            assertThat(fixture.cancelled.await(5, TimeUnit.SECONDS)).isTrue();
            cursor.close();
            assertThat(cursor.completion()).isEmpty();
            assertThat(fixture.statusCalls).hasValue(0);
            assertThat(fixture.closeCalls).hasValue(1);
        }
    }

    @Test
    void knownInvalidAdmissionIsClosedWithoutFlightAndUnknownIdIsNotInvented() throws Exception {
        for (String mode : List.of("echo", "expiry", "expired")) {
            try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
                fixture.receiptMode = mode;
                assertThatThrownBy(() -> rest.trainingDatasets().openRange(range(), TIMEOUT))
                        .isInstanceOf(PangrovaClientException.class);
                assertThat(fixture.flightCalls).hasValue(0);
                assertThat(fixture.statusCalls).hasValue(0);
                assertThat(fixture.closeCalls).hasValue(1);
            }
        }
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.receiptMode = "unknown";
            assertThatThrownBy(() -> rest.trainingDatasets().openRange(range(), TIMEOUT))
                    .isInstanceOf(PangrovaProtocolException.class).hasMessageContaining("outcome is unknown");
            assertThat(fixture.openRequests).hasSize(1);
            assertThat(fixture.flightCalls).hasValue(0);
            assertThat(fixture.closeCalls).hasValue(0);
        }
    }

    @Test
    void wrongSchemaOrLiveIdentityClosesWithoutCompletion() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.wrongSchema = true;
            assertThatThrownBy(() -> rest.trainingDatasets().openRange(range(), TIMEOUT))
                    .isInstanceOf(PangrovaProtocolException.class).hasMessageContaining("schema");
            assertThat(fixture.flightCalls).hasValue(1);
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(fixture.statusCalls).hasValue(0);
        }
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.wrongLiveIdentity = true;
            try (var cursor = rest.trainingDatasets().openRange(range(), TIMEOUT)) {
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.next()).isTrue();
                assertThatThrownBy(cursor::next).isInstanceOf(PangrovaProtocolException.class)
                        .hasMessageContaining("exact live identity");
                assertThat(cursor.completion()).isEmpty();
            }
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(fixture.statusCalls).hasValue(1);
        }
    }

    @Test
    void closeFailureIsVisibleAndNeverReplayedOrReportedAsCompletion() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.closeFailure = true;
            try (var cursor = rest.trainingDatasets().openRange(range(), TIMEOUT)) {
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.next()).isTrue();
                assertThatThrownBy(cursor::next).isInstanceOf(PangrovaServerException.class)
                        .hasMessageContaining("Fixture close unavailable");
                assertThat(cursor.completion()).isEmpty();
            }
            assertThat(fixture.closeCalls).hasValue(1);
        }
        try (var fixture = new Fixture(2); var rest = fixture.client(false)) {
            fixture.closeFailure = true;
            try (var cursor = rest.trainingDatasets().openRange(range(), TIMEOUT)) {
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.next()).isTrue();
                assertThatThrownBy(cursor::next).isInstanceOf(PangrovaClientException.class)
                        .satisfies(error -> {
                            assertThat(((PangrovaClientException) error).errorCode())
                                    .isEqualTo("DATASET_READ_CARDINALITY_MISMATCH");
                            assertThat(error.getSuppressed()).hasSize(1);
                            assertThat(error.getSuppressed()[0]).isInstanceOf(PangrovaServerException.class);
                        });
            }
            assertThat(fixture.closeCalls).hasValue(1);
        }
    }

    @Test
    void actualAdmittedLeaseExpiryStopsFurtherRowDeliveryAndClosesExactlyOnce() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.receiptMode = "short-lease";
            try (var cursor = rest.trainingDatasets().openRange(range(), TIMEOUT)) {
                assertThat(cursor.next()).isTrue();
                long remaining = Math.max(0, Duration.between(Instant.now(), cursor.expiresAt()).toMillis());
                // The actual receipt's expiry is the condition, not an arbitrary scheduling delay.
                TimeUnit.MILLISECONDS.sleep(remaining + 20);
                assertThatThrownBy(() -> cursor.value(0)).isInstanceOf(PangrovaClientException.class)
                        .satisfies(error -> assertThat(((PangrovaClientException) error).errorCode())
                                .isEqualTo("DATASET_RETENTION_EXPIRED"));
                assertThat(cursor.completion()).isEmpty();
            }
            assertThat(fixture.closeCalls).hasValue(1);
            assertThat(fixture.statusCalls).hasValue(0);
        }
    }

    @Test
    void successfulButNon204CloseIsNotAcceptedOrReplayed() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            fixture.nonAcknowledgingClose = true;
            try (var cursor = rest.trainingDatasets().openRange(range(), TIMEOUT)) {
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.next()).isTrue();
                assertThatThrownBy(cursor::next).isInstanceOf(PangrovaProtocolException.class)
                        .hasMessageContaining("requires HTTP 204");
                assertThat(cursor.completion()).isEmpty();
            }
            assertThat(fixture.closeCalls).hasValue(1);
        }
    }

    @Test
    void invalidLocalModeAndRetentionNeverIssueAdmission() throws Exception {
        try (var fixture = new Fixture(3); var rest = fixture.client(false)) {
            var datasets = rest.trainingDatasets();
            assertThatThrownBy(() -> datasets.openSnapshot(range().versionStatus(), TIMEOUT))
                    .isInstanceOf(IllegalArgumentException.class);
            var expired = status(DatasetReadStrategy.MATERIALIZED, Instant.ofEpochMilli(1));
            assertThatThrownBy(() -> datasets.openRange(new DatasetRangeRequest(expired, START, STOP, COLUMNS), TIMEOUT))
                    .isInstanceOf(PangrovaClientException.class);
            assertThat(fixture.openRequests).isEmpty();
            assertThat(fixture.closeCalls).hasValue(0);
        }
    }

    private static DatasetRangeRequest range() {
        return new DatasetRangeRequest(status(DatasetReadStrategy.MATERIALIZED, Instant.now().plusSeconds(60)),
                START, STOP, COLUMNS);
    }

    private static DatasetRangeRequest logicalRange() {
        return new DatasetRangeRequest(status(DatasetReadStrategy.MATERIALIZED, Instant.now().plusSeconds(60),
                STOP + 3), START, STOP + 3, COLUMNS);
    }

    private static DatasetVersionStatus status(DatasetReadStrategy strategy, Instant expires) {
        return status(strategy, expires, STOP);
    }

    private static DatasetVersionStatus status(DatasetReadStrategy strategy, Instant expires, long count) {
        boolean materialized = strategy == DatasetReadStrategy.MATERIALIZED;
        return new DatasetVersionStatus(ID, DatasetVersionState.PUBLISHED, strategy,
                materialized ? DatasetReadCapability.MATERIALIZED_RANGE : DatasetReadCapability.SNAPSHOT_SQL,
                DIGEST, DIGEST, COLUMNS, materialized ? count : null,
                materialized ? DatasetVersionStatus.MATERIALIZED_ORDER_VERSION : null,
                materialized ? 0 : null, expires.toEpochMilli(), materialized ? "generation" : null,
                materialized ? "job" : null, List.of(new SourceVersion("lake.raw.samples", "ICEBERG", "1")));
    }

    private static JsonNode expectedRange(DatasetRangeRequest request) throws IOException {
        return JsonMapperFactory.reader().readTree(JsonMapperFactory.writer().writeValueAsBytes(
                DatasetMetadataWire.payload(request)));
    }

    private static final class Fixture implements AutoCloseable {
        private final int rows;
        private final RootAllocator allocator = new RootAllocator(32L * 1024 * 1024);
        private final java.util.concurrent.ExecutorService writer = Executors.newSingleThreadExecutor();
        private final AtomicReference<Read> active = new AtomicReference<>();
        private final AtomicReference<Read> closedRead = new AtomicReference<>();
        private final AtomicInteger drainCalls = new AtomicInteger();
        private final AtomicInteger overlapCalls = new AtomicInteger();
        private final AtomicInteger statusCalls = new AtomicInteger();
        private final AtomicInteger closeCalls = new AtomicInteger();
        private final AtomicInteger flightCalls = new AtomicInteger();
        private final AtomicInteger alternateMetadata = new AtomicInteger();
        private final AtomicInteger alternateDatasetOrStatus = new AtomicInteger();
        private final CountDownLatch cancelled = new CountDownLatch(1);
        private final List<JsonNode> plannedRequests = new CopyOnWriteArrayList<>();
        private final List<JsonNode> openRequests = new CopyOnWriteArrayList<>();
        private final List<String> openPaths = new CopyOnWriteArrayList<>();
        private final FlightServer flight;
        private final HttpsServer origin;
        private final HttpsServer alternate;
        private volatile boolean interimStatus;
        private volatile boolean terminalFailure;
        private volatile boolean holdOpen;
        private volatile boolean wrongSchema;
        private volatile boolean dictionaryPages;
        private volatile boolean physicalPages;
        private volatile boolean repeatPosition;
        private volatile boolean splitPhysical;
        private volatile String physicalPayloadOrdinal = "2";
        private volatile boolean wrongLiveIdentity;
        private volatile boolean closeFailure;
        private volatile boolean nonAcknowledgingClose;
        private volatile String receiptMode = "exact";
        private volatile String terminalStreamMode = "exact";
        private volatile String drainMode = "exact";

        Fixture(int rows) throws Exception {
            this.rows = rows;
            flight = FlightServer.builder(allocator, Location.forGrpcTls("0.0.0.0", 0), new Producer())
                    .useTls(identity.certificateChain().toFile(), identity.privateKey().toFile()).build().start();
            origin = https();
            origin.createContext("/v1/training-datasets", this::dataset);
            origin.createContext("/v1/query/", this::status);
            origin.createContext("/v1/namespaces", exchange -> {
                requireAuthentication(exchange);
                send(exchange, 503, Map.of("error_code", "UNAVAILABLE", "message", "Fixture alternate required"));
            });
            alternate = https();
            alternate.createContext("/v1/namespaces", exchange -> {
                requireAuthentication(exchange);
                alternateMetadata.incrementAndGet();
                send(exchange, 200, Map.of("namespaces", List.of(List.of("alternate-catalog"))));
            });
            alternate.createContext("/v1/", exchange -> {
                alternateDatasetOrStatus.incrementAndGet();
                send(exchange, 503, Map.of("error_code", "WRONG_ORIGIN", "message", "Read belongs to its origin"));
            });
            origin.start();
            alternate.start();
        }

        private PangrovaRestClient client(boolean failover) {
            var builder = PangrovaRestClient.builder().coordinatorHost("localhost")
                    .coordinatorPort(origin.getAddress().getPort()).useTls(true).trustStorePath(trustStore.toString())
                    .trustStorePassword("fixture-password").bearerToken(TOKEN).requestTimeout(Duration.ofSeconds(3))
                    .resultTransportSecurity(new ResultTransportSecurity(true, authority.root(), null, null))
                    .retryPolicy(new RetryPolicy(1, Duration.ZERO, Duration.ZERO, 1.0));
            if (failover) {
                builder.connectionPoolConfig(ConnectionPoolConfig.withFailover(List.of(
                        "localhost:" + origin.getAddress().getPort(), "localhost:" + alternate.getAddress().getPort())));
            }
            return builder.build();
        }

        private void dataset(HttpExchange exchange) throws IOException {
            requireAuthentication(exchange);
            if ("GET".equals(exchange.getRequestMethod())
                    && exchange.getRequestURI().getPath().equals("/v1/training-datasets/lake/training/samples/versions/7")) {
                var status = JsonMapperFactory.create().createObjectNode();
                status.put("catalog", "lake").put("schema", "training").put("name", "samples").put("version", 7)
                        .put("state", "PUBLISHED").put("manifestSha256", DIGEST).put("schemaSha256", DIGEST)
                        .put("readStrategy", "SNAPSHOT").put("readCapability", "SNAPSHOT_SQL")
                        .put("retentionUntilEpochMs", Instant.now().plusSeconds(60).toEpochMilli())
                        .putNull("generation").putNull("splitRowCounts").putNull("orderVersion").putNull("epoch")
                        .putNull("jobId");
                status.putArray("columns").add("id").add("payload");
                status.putArray("sourceVersions").addObject().put("sourceId", "lake.raw.samples")
                        .put("format", "LANCE").put("snapshot", "7");
                status.putObject("physicalRead").put("contractVersion", DatasetPhysicalRead.CONTRACT_VERSION)
                        .putNull("planSha256").put("maxPageRows", 64);
                send(exchange, 200, status);
                return;
            }
            if ("DELETE".equals(exchange.getRequestMethod())) {
                closeRead(exchange);
                return;
            }
            assertThat(exchange.getRequestMethod()).isEqualTo("POST");
            String path = exchange.getRequestURI().getPath();
            JsonNode body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
            if (path.endsWith("/blob-window")) {
                assertThat(path).isEqualTo("/v1/training-datasets/lake/training/samples/versions/7/blob-window");
                assertThat(body).isEqualTo(JsonMapperFactory.reader().readTree(
                        "{\"manifestSha256\":\"" + DIGEST
                                + "\",\"column\":\"payload\",\"rowId\":9,\"offset\":1,\"length\":2}"));
                send(exchange, 200, Map.of("manifestSha256", DIGEST, "sourceManifestSha256", "b".repeat(64),
                        "isNull", false, "sizeBytes", 3, "dataBase64", "CxY="));
                return;
            }
            if (path.endsWith("/physical-members")) {
                assertThat(physicalPages).isTrue();
                assertThat(active.get()).isNull();
                assertThat(body.path("after").isNull()).isTrue();
                var metadata = JsonMapperFactory.create().createObjectNode();
                metadata.put("manifestSha256", DIGEST);
                metadata.put("planSha256", DIGEST);
                metadata.putArray("checkpointTokens").add(new DatasetPhysicalCheckpoint(
                        DIGEST, "b".repeat(64), -1, false).token());
                metadata.putNull("nextMemberId");
                send(exchange, 200, metadata);
                return;
            }
            if (path.endsWith("/next-page")) {
                // The actual consumer must release its joined prior page before the next plan.
                assertThat(active.get()).isNull();
                plannedRequests.add(body);
                long end = Math.min(body.get("start").longValue() + rows, body.get("stop").longValue());
                send(exchange, 200, Map.of("range", body, "pageStop", end,
                        "fullObjectBytes", DatasetPage.MAX_FULL_OBJECT_BYTES, "objectCount", 1));
                return;
            }
            DatasetBlobWindow blob = null;
            if (path.endsWith("/blob-flight")) {
                assertThat(path).isEqualTo("/v1/training-datasets/lake/training/samples/versions/7/blob-flight");
                assertThat(body.path("manifestSha256").asText()).isEqualTo(DIGEST);
                blob = new DatasetBlobWindow(body.path("column").asText(), body.path("rowId").longValue(),
                        body.path("offset").longValue(), body.path("length").intValue());
                if (blob.rowId() == 12) {
                    send(exchange, 400, Map.of("error_code", "ROW_MISSING", "message", "Original row is missing"));
                    return;
                }
            }
            openRequests.add(body);
            openPaths.add(path);
            var slice = path.endsWith("/physical-page") ? physicalSlice(body) : null;
            var read = new Read(UUID.randomUUID().toString(), slice, blob);
            if (!active.compareAndSet(null, read)) {
                overlapCalls.incrementAndGet();
                send(exchange, 503, Map.of("error_code", "CAPACITY", "message", "Fixture read slot still owned"));
                return;
            }
            var reply = JsonMapperFactory.create().createObjectNode();
            if (!"unknown".equals(receiptMode)) {
                reply.put("readId", read.id);
            }
            reply.set("resultEndpoint", JsonMapperFactory.create().valueToTree(endpoint(read)));
            long expiry = switch (receiptMode) {
                case "expiry" -> Instant.now().plusSeconds(300).toEpochMilli();
                case "expired" -> Instant.now().minusSeconds(1).toEpochMilli();
                case "short-lease" -> Instant.now().plusSeconds(5).toEpochMilli();
                default -> Instant.now().plusSeconds(30).toEpochMilli();
            };
            if (path.endsWith("/physical-page")) {
                assertThat(physicalPages).isTrue();
                reply.put("manifestSha256", DIGEST);
                reply.put("admissionDeadlineEpochMs", expiry);
                var scope = JsonMapperFactory.create().createObjectNode();
                scope.put("catalog", ID.catalog());
                scope.put("schema", ID.schema());
                scope.put("name", ID.name());
                scope.put("version", ID.version());
                scope.put("schemaSha256", DIGEST);
                scope.set("columns", body.get("columns"));
                scope.set("checkpointToken", body.get("checkpointToken"));
                scope.set("maxRows", body.get("maxRows"));
                var physical = JsonMapperFactory.create().createObjectNode();
                physical.set("read", reply);
                physical.set("scope", scope);
                send(exchange, 200, physical);
                return;
            }
            if (path.endsWith("/open-snapshot") || blob != null) {
                reply.put("manifestSha256", body.get("manifestSha256").textValue());
                reply.put("admissionDeadlineEpochMs", expiry);
            } else {
                assertThat(path).isEqualTo("/v1/training-datasets/open-range");
                ObjectNode echo = body.deepCopy();
                if ("echo".equals(receiptMode)) {
                    echo.put("stop", STOP + 1);
                }
                reply.set("range", echo);
                reply.put("expiresAtEpochMs", expiry);
            }
            send(exchange, 200, reply);
        }

        private PhysicalSlice physicalSlice(JsonNode body) {
            var checkpoint = DatasetPhysicalCheckpoint.fromToken(body.path("checkpointToken").asText());
            assertThat(checkpoint.planSha256()).isEqualTo(DIGEST);
            assertThat(checkpoint.memberId()).isEqualTo("b".repeat(64));
            assertThat(checkpoint.exhausted()).isFalse();
            int offset = 0;
            while (offset < rows && physicalPosition(offset) <= checkpoint.confirmedPosition()) offset++;
            return new PhysicalSlice(offset, Math.min(rows - offset, body.path("maxRows").intValue()));
        }

        private static long physicalPosition(int row) {
            return 2L + row * 3L;
        }

        private record PhysicalSlice(int offset, int count) {}

        private void closeRead(HttpExchange exchange) throws IOException {
            var read = active.get();
            assertThat(read).isNotNull();
            assertThat(exchange.getRequestURI().getPath()).isEqualTo("/v1/training-datasets/reads/" + read.id);
            closeCalls.incrementAndGet();
            if (closeFailure) {
                send(exchange, 503, Map.of("error_code", "UNAVAILABLE", "message", "Fixture close unavailable"));
            } else if (nonAcknowledgingClose) {
                send(exchange, 200, Map.of("status", "not-close-acknowledgement"));
            } else {
                closedRead.set(read);
                active.compareAndSet(read, null);
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
            }
        }

        private void status(HttpExchange exchange) throws IOException {
            requireAuthentication(exchange);
            boolean drain = exchange.getRequestURI().getQuery().contains("until=DRAINED");
            var read = drain ? closedRead.get() : active.get();
            assertThat(read).isNotNull();
            assertThat(exchange.getRequestURI().getPath()).isEqualTo("/v1/query/" + read.id + "/state");
            if (drain) {
                assertThat(active.get()).isNull();
                assertThat(read.blob).isNotNull();
                assertThat(exchange.getRequestURI().getQuery()).contains("afterVersion=" + read.statusCalls.get());
            } else {
                assertThat(exchange.getRequestURI().getQuery()).contains("until=TERMINAL");
            }
            assertThat(exchange.getRequestHeaders().getFirst(QueryOwnerEndpoint.ROUTE_HEADER)).isNull();
            assertThat(exchange.getRequestHeaders().getFirst("X-Pangrova-Query-Observer")).isNotBlank();
            assertThat(read.sent.get()).isTrue();
            statusCalls.incrementAndGet();
            int count = read.statusCalls.incrementAndGet();
            String queryId = wrongLiveIdentity ? UUID.randomUUID().toString() : read.id;
            if (drain) {
                int drains = drainCalls.incrementAndGet();
                if ("unknown".equals(drainMode)) {
                    send(exchange, 404, Map.of("message", "Original drain unavailable"));
                    return;
                }
                if ("failed".equals(drainMode)) {
                    send(exchange, 200, Map.of("query_id", queryId, "state", "FAILED",
                            "result_disposition", "NONE", "version", count, "drained", true));
                    return;
                }
                var result = "different".equals(drainMode)
                        ? new ResultEndpoint("localhost", flight.getPort(), "unrelated-result", "grpc+tls")
                        : endpoint(read);
                boolean drained = !"never".equals(drainMode) && (!"delayed".equals(drainMode) || drains > 1);
                send(exchange, 200, Map.of("query_id", queryId, "state", "FINISHED",
                        "result_disposition", "STREAM", "result_endpoint", result,
                        "version", count, "drained", drained));
                return;
            }
            if (terminalFailure) {
                send(exchange, 200, Map.of("query_id", queryId, "state", "FAILED",
                        "result_disposition", "NONE", "version", count, "drained", false));
            } else {
                boolean finishing = interimStatus && count == 1;
                if (!finishing && "resultless".equals(terminalStreamMode)) {
                    send(exchange, 200, Map.of("query_id", queryId, "state", "FINISHED",
                            "result_disposition", "NONE", "version", count, "drained", false));
                    return;
                }
                var result = !finishing && "different-stream".equals(terminalStreamMode)
                        ? new ResultEndpoint("localhost", flight.getPort(), "fixture-other-attempt", "grpc+tls")
                        : endpoint(read);
                send(exchange, 200, Map.of("query_id", queryId, "state", finishing ? "FINISHING" : "FINISHED",
                        "result_disposition", "STREAM", "result_endpoint", result,
                        "version", count, "drained", false));
            }
        }

        private ResultEndpoint endpoint(Read read) {
            return new ResultEndpoint("localhost", flight.getPort(), read.id, "grpc+tls");
        }

        private final class Producer extends NoOpFlightProducer {
            @Override
            public void getStream(FlightProducer.CallContext context, Ticket ticket,
                    FlightProducer.ServerStreamListener listener) {
                var read = active.get();
                assertThat(read).isNotNull();
                assertThat(new String(ticket.getBytes(), StandardCharsets.UTF_8)).isEqualTo(read.id);
                int page = flightCalls.incrementAndGet();
                listener.setOnCancelHandler(cancelled::countDown);
                writer.execute(() -> {
                    if (read.blob != null) {
                        produceBlob(read, listener);
                    } else if (physicalPages) {
                        producePhysical(read, listener);
                    } else if (dictionaryPages) {
                        DatasetReadFlightTestData.produceDictionary(
                                allocator, rows, listener, page, () -> read.sent.set(true));
                    } else {
                        produce(read, listener);
                    }
                });
            }

            private void produceBlob(Read read, FlightProducer.ServerStreamListener listener) {
                var bytes = new org.apache.arrow.vector.types.pojo.ArrowType.Binary();
                var fields = List.of(ordinalField("manifest_sha256", bytes, read.blob.rowId() == 16, "0"),
                        ordinalField("source_manifest_sha256", bytes, false, "1"),
                        ordinalField("size_bytes", new org.apache.arrow.vector.types.pojo.ArrowType.Int(64, true),
                                true, "2"), ordinalField("data", bytes, true, "3"));
                try (var root = VectorSchemaRoot.create(new org.apache.arrow.vector.types.pojo.Schema(fields),
                        allocator)) {
                    listener.start(root);
                    root.allocateNew();
                    var hex = java.util.HexFormat.of();
                    String manifest = read.blob.rowId() == 13 ? "c".repeat(64) : DIGEST;
                    ((VarBinaryVector) root.getVector(0)).setSafe(0, hex.parseHex(manifest));
                    ((VarBinaryVector) root.getVector(1)).setSafe(0, hex.parseHex("b".repeat(64)));
                    var size = (BigIntVector) root.getVector(2);
                    var payload = (VarBinaryVector) root.getVector(3);
                    if (read.blob.rowId() == 10) {
                        size.setNull(0);
                        payload.setNull(0);
                    } else {
                        size.setSafe(0, read.blob.rowId() == 11 ? 0 : 3);
                        int length = read.blob.rowId() == 14 ? 1 : read.blob.length();
                        payload.setSafe(0, java.util.Arrays.copyOf(new byte[]{11, 22}, length));
                    }
                    root.setRowCount(read.blob.rowId() == 15 ? 0 : 1);
                    listener.putNext();
                    if (holdOpen) {
                        if (!cancelled.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Fixture retained Blob stream was not closed");
                        }
                        return;
                    }
                    read.sent.set(true);
                    listener.completed();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    listener.error(interrupted);
                } catch (RuntimeException failure) {
                    listener.error(failure);
                }
            }

            private void producePhysical(Read read, FlightProducer.ServerStreamListener listener) {
                var fields = List.of(
                        ordinalField(DatasetPhysicalWire.POSITION,
                                new org.apache.arrow.vector.types.pojo.ArrowType.Int(64, true), false, "0"),
                        ordinalField("id", new org.apache.arrow.vector.types.pojo.ArrowType.Int(64, true), true, "1"),
                        ordinalField("payload", new org.apache.arrow.vector.types.pojo.ArrowType.Binary(),
                                true, physicalPayloadOrdinal));
                var schema = new org.apache.arrow.vector.types.pojo.Schema(fields);
                try (var root = VectorSchemaRoot.create(schema, allocator)) {
                    listener.start(root);
                    root.allocateNew();
                    var slice = java.util.Objects.requireNonNull(read.slice);
                    int pending = 0;
                    for (int index = 0; index < slice.count(); index++) {
                        if (splitPhysical && pending == 2) {
                            root.setRowCount(pending);
                            listener.putNext();
                            root.allocateNew();
                            pending = 0;
                        }
                        int row = pending++;
                        int original = slice.offset() + index;
                        ((BigIntVector) root.getVector(0)).setSafe(row, physicalPosition(repeatPosition ? 0 : original));
                        ((BigIntVector) root.getVector(1)).setSafe(row, 41L + original);
                        var binary = (VarBinaryVector) root.getVector(2);
                        if (original == 1) binary.setNull(row);
                        else binary.setSafe(row, new byte[]{(byte) (original + 1)});
                    }
                    root.setRowCount(pending);
                    if (pending > 0) listener.putNext();
                    read.sent.set(true);
                    if (!holdOpen) listener.completed();
                } catch (RuntimeException failure) {
                    listener.error(failure);
                }
            }

            private org.apache.arrow.vector.types.pojo.Field ordinalField(String name,
                    org.apache.arrow.vector.types.pojo.ArrowType type, boolean nullable, String ordinal) {
                var metadata = ordinal == null ? Map.<String, String>of() : Map.of("pangrova:result:ordinal", ordinal);
                var fieldType = new org.apache.arrow.vector.types.pojo.FieldType(nullable, type, null, metadata);
                return new org.apache.arrow.vector.types.pojo.Field(name, fieldType, List.of());
            }

            private void produce(Read read, FlightProducer.ServerStreamListener listener) {
                try (var root = VectorSchemaRoot.of(new BigIntVector(wrongSchema ? "wrong" : "id", allocator),
                        new VarBinaryVector("payload", allocator))) {
                    listener.start(root);
                    for (int start = 0; start < rows; start += 2) {
                        root.allocateNew();
                        int count = Math.min(2, rows - start);
                        for (int row = 0; row < count; row++) {
                            int number = start + row;
                            ((BigIntVector) root.getVector(0)).setSafe(row, 41L + number);
                            var binary = (VarBinaryVector) root.getVector(1);
                            if (number == 1) binary.setNull(row);
                            else binary.setSafe(row, new byte[]{(byte) (number + 1)});
                        }
                        root.setRowCount(count);
                        listener.putNext();
                        if (holdOpen) {
                            if (!cancelled.await(5, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("Fixture result stream was not closed");
                            }
                            return;
                        }
                        root.clear();
                    }
                    read.sent.set(true);
                    listener.completed();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    listener.error(interrupted);
                } catch (RuntimeException failure) {
                    listener.error(failure);
                }
            }
        }

        @Override
        public void close() throws Exception {
            origin.stop(0);
            alternate.stop(0);
            try {
                flight.close();
            } finally {
                writer.shutdownNow();
                try {
                    assertThat(writer.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
                } finally {
                    allocator.close();
                }
            }
        }

        private static HttpsServer https() throws Exception {
            var server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            return server;
        }

        private static void requireAuthentication(HttpExchange exchange) {
            assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer " + TOKEN);
        }

        private static void send(HttpExchange exchange, int status, Object body) throws IOException {
            byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(body);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        }

        private static final class Read {
            private final String id;
            private final PhysicalSlice slice;
            private final DatasetBlobWindow blob;
            private final AtomicBoolean sent = new AtomicBoolean();
            private final AtomicInteger statusCalls = new AtomicInteger();

            Read(String id, PhysicalSlice slice, DatasetBlobWindow blob) {
                this.id = id;
                this.slice = slice;
                this.blob = blob;
            }
        }
    }
}
