package org.pangrova.server.coordinator.http.endpoint.file;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.enums.StageTransferKind;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.protocol.rest.file.StageExactPublicationHttp;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Pure, non-authorizing metadata projections over the ordinary Stage wire contract. */
class StageExactPublicationWireTest {
    private static final UUID PUBLICATION = UUID.fromString("12345678-cdef-4abc-8def-123456789abc");
    private static final String SOURCE = "a".repeat(64);
    private static final String TENANT = "b".repeat(64);
    private static final String CONTENT = "c".repeat(64);
    private static final String EMPTY_CONTENT = Sha256Digests.sha256Hex(new byte[0]);
    private static final String BACKEND = "d".repeat(64);
    private static final String MIME = "application/octet-stream";
    private static final String RELATIVE = "publications/" + TENANT + "/" + PUBLICATION;
    private static final long PART_BYTES = 8L * 1024 * 1024;
    private static final long SIZE = 2 * PART_BYTES + 137;

    @ParameterizedTest
    @EnumSource(value = StorageType.class, names = {"S3", "OSS"})
    void singleEmptyContentAndHistoricalSelectionMatchOrdinaryWireValues(StorageType provider) throws Exception {
        var content = content(0);
        var target = target(provider, 0);
        var revision = target.acknowledged("fixture-version");
        var reservation = new StageExactPublication.Reservation(PUBLICATION, content, RELATIVE, target);
        var expected = candidate(provider, 0);
        assertThat(StageExactPublicationWire.write(content)).isEqualTo(expected.content());
        assertThat(StageExactPublicationWire.write(reservation)).isEqualTo(expected);
        var decoded = StageExactPublicationWire.readSingle(
                roundTrip(expected, StageExactPublicationHttp.Candidate.class));
        assertThat(decoded).isEqualTo(new StageExactPublication.ReservationCandidate(PUBLICATION, content, target));
        assertThat(StageExactPublicationWire.read(expected.content())).isEqualTo(content);
        var selected = new StageExactPublication.Selection(PUBLICATION, content.object(), BACKEND, revision);
        var selectedWire = new StageExactPublicationHttp.Selected(PUBLICATION, TENANT, EMPTY_CONTENT, 0,
                BACKEND, revision);
        assertThat(roundTrip(StageExactPublicationWire.write(selected), StageExactPublicationHttp.Selected.class))
                .isEqualTo(selectedWire);
    }

    @ParameterizedTest
    @EnumSource(value = StorageType.class, names = {"S3", "OSS"})
    void threeOrdinaryMultipartStatesPreservePlanCursorAndRevision(StorageType provider) throws Exception {
        var content = content(SIZE);
        var target = target(provider, SIZE);
        var reservation = new StageExactPublication.Reservation(PUBLICATION, content, RELATIVE, target,
                StageTransferKind.MULTIPART);
        var plan = StageExactMultipartPublication.Plan.of(SIZE);
        var upload = new ReservedMultipartUpload(target, "fixture-upload");
        var revision = target.acknowledged("fixture-original-version");
        assertThat(plan.partCount()).isEqualTo(3);
        var candidate = candidate(provider, SIZE);

        var proposed = new StageExactMultipartPublication.State(reservation, plan, Optional.empty(), 0,
                Optional.empty());
        var proposedWire = new StageExactPublicationHttp.MultipartState(candidate, PART_BYTES, 3,
                null, 0, null);
        compare(proposed, proposedWire);

        var uploading = new StageExactMultipartPublication.State(reservation, plan, Optional.of(upload), 1,
                Optional.empty());
        var uploadingWire = new StageExactPublicationHttp.MultipartState(candidate, PART_BYTES, 3,
                upload.uploadId(), 1, null);
        compare(uploading, uploadingWire);

        var completed = new StageExactMultipartPublication.State(reservation, plan, Optional.of(upload),
                3, Optional.of(revision));
        var completedWire = new StageExactPublicationHttp.MultipartState(candidate, PART_BYTES, 3,
                upload.uploadId(), 3, revision);
        compare(completed, completedWire);
        assertThat(StageExactPublicationWire.readMultipart(candidate)).isEqualTo(reservation);
    }

    @ParameterizedTest
    @EnumSource(value = StorageType.class, names = {"S3", "OSS"})
    void orderedLastPartAndTerminalEmptyPageUseExactCursor(StorageType provider) throws Exception {
        var plan = StageExactMultipartPublication.Plan.of(target(provider, SIZE).sizeBytes());
        var last = plan.part(3);
        var window = new StageExactPublicationHttp.PartWindow(3, 2 * PART_BYTES, 137);
        assertThat(last).isEqualTo(new StageExactMultipartPublication.Part(3, 2 * PART_BYTES, 137));
        var receipt = new UploadedPart(3, "fixture-part-etag", 137);
        var wireReceipt = new StageExactPublicationHttp.PartReceipt(3, receipt.etag(), 137);
        var page = new StageExactMultipartPublication.PartPage(2, 3, List.of(receipt));
        var wirePage = new StageExactPublicationHttp.PartPage(2, 3, List.of(wireReceipt));
        var terminal = new StageExactMultipartPublication.PartPage(3, 3, List.of());
        var wireTerminal = new StageExactPublicationHttp.PartPage(3, 3, List.of());
        assertThat(StageExactPublicationWire.read(roundTrip(window, StageExactPublicationHttp.PartWindow.class)))
                .isEqualTo(last);
        assertThat(StageExactPublicationWire.read(roundTrip(wireReceipt, StageExactPublicationHttp.PartReceipt.class)))
                .isEqualTo(receipt);
        assertThat(roundTrip(StageExactPublicationWire.write(page), StageExactPublicationHttp.PartPage.class))
                .isEqualTo(wirePage);
        assertThat(roundTrip(StageExactPublicationWire.write(terminal), StageExactPublicationHttp.PartPage.class))
                .isEqualTo(wireTerminal);
    }

    private static void compare(StageExactMultipartPublication.State domain,
            StageExactPublicationHttp.MultipartState wire) throws Exception {
        assertThat(StageExactPublicationWire.write(domain)).isEqualTo(wire);
        assertThat(StageExactPublicationWire.read(roundTrip(wire, StageExactPublicationHttp.MultipartState.class)))
                .isEqualTo(domain);
    }

    private static StageImportManifest.CopyReceipt content(long size) {
        return new StageImportManifest.CopyReceipt(SOURCE, new BlobObjectId(TENANT, checksum(size), size), BACKEND, MIME);
    }

    private static String checksum(long size) {
        return size == 0 ? EMPTY_CONTENT : CONTENT;
    }

    private static ExactObjectRevision.Target target(StorageType provider, long size) {
        return new ExactObjectRevision.Target(provider, BACKEND, "fixture/" + RELATIVE, size);
    }

    private static StageExactPublicationHttp.Candidate candidate(StorageType provider, long size) {
        return new StageExactPublicationHttp.Candidate(PUBLICATION,
                new StageExactPublicationHttp.Content(SOURCE, TENANT, checksum(size), size, BACKEND, MIME),
                target(provider, size));
    }

    private static <T> T roundTrip(T wire, Class<T> type) throws Exception {
        var mapper = JsonMapperFactory.create();
        return mapper.readValue(mapper.writeValueAsBytes(wire), type);
    }
}
