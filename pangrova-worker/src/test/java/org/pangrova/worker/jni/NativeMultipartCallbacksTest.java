package org.pangrova.worker.jni;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.generation.api.enums.MultipartPhase;
import org.pangrova.generation.api.execution.GenerationMultipart;
import org.pangrova.generation.api.execution.GenerationMultipart.Completion;
import org.pangrova.generation.api.execution.GenerationMultipart.Draft;
import org.pangrova.generation.api.execution.GenerationMultipart.MeasuredReadback;
import org.pangrova.generation.api.execution.GenerationMultipart.Part;
import org.pangrova.generation.api.execution.GenerationMultipart.State;
import org.pangrova.generation.api.execution.GenerationMultipartControl;
import org.pangrova.generation.api.execution.GenerationMultipartRequest;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class NativeMultipartCallbacksTest {
    private static final String TARGET = "oss://test-bucket/exports/chunk";
    private static final String HASH = "1".repeat(64);
    private static final long SIZE = GenerationMultipart.PART_BYTES + 137;
    private static final String UPLOAD = "original-upload";
    private static final String VERSION = "original-version";
    private static final String ETAG = "completed-etag";
    private static final Draft DRAFT = new Draft(0, HASH, SIZE);
    private static final Part PART = new Part(1, GenerationMultipart.PART_BYTES, "original-part");
    private static final Completion COMPLETION = new Completion(VERSION, ETAG);
    private static final MeasuredReadback READBACK = new MeasuredReadback(StorageType.OSS, TARGET, VERSION, SIZE, HASH);

    @Test
    void exchangesOriginalReceiptOperationsThroughTheExistingOwner() {
        var owner = new RecordingOwner();
        var callbacks = new NativeMultipartCallbacks(owner);
        var snapshot = callbacks.reserve(0, bytes(TARGET), HexFormat.of().parseHex(HASH), SIZE);
        assertThat(snapshot.target()).isEqualTo(bytes(TARGET));
        assertThat(snapshot.size()).isEqualTo(SIZE);
        assertThat(snapshot.sha256()).isEqualTo(HexFormat.of().parseHex(HASH));
        assertThat(snapshot.phase()).isEqualTo(bytes(MultipartPhase.RESERVED.name()));
        callbacks.beginInitiation(0);
        callbacks.recordUpload(0, bytes(UPLOAD));
        callbacks.beginPart(0, 1);
        callbacks.recordPart(0, bytes(UPLOAD), 1, PART.sizeBytes(), bytes(PART.etag()));
        var page = callbacks.partsAfter(0, 0);
        assertThat(page).hasSize(1);
        assertThat(page[0].number()).isEqualTo(PART.number());
        assertThat(page[0].size()).isEqualTo(PART.sizeBytes());
        assertThat(page[0].etag()).isEqualTo(bytes(PART.etag()));
        callbacks.beginCompletion(0);
        callbacks.recordCompletion(0, bytes(UPLOAD), bytes(VERSION), bytes(ETAG));
        callbacks.recordVerified(0, bytes(StorageType.OSS.name()), bytes(TARGET), bytes(VERSION),
                SIZE, HexFormat.of().parseHex(HASH));
        callbacks.load(0);
        callbacks.beginAbort(1);
        callbacks.recordAbort(1, bytes(UPLOAD));

        assertThat(owner.operations).containsExactly(
                new GenerationMultipartRequest.Reserve(DRAFT, TARGET),
                new GenerationMultipartRequest.BeginInitiation(0),
                new GenerationMultipartRequest.RecordUpload(0, UPLOAD),
                new GenerationMultipartRequest.BeginPart(0, 1),
                new GenerationMultipartRequest.RecordPart(0, UPLOAD, PART),
                new GenerationMultipartRequest.PartsAfter(0, 0),
                new GenerationMultipartRequest.BeginCompletion(0),
                new GenerationMultipartRequest.RecordCompletion(0, UPLOAD, COMPLETION),
                new GenerationMultipartRequest.RecordVerified(0, READBACK),
                new GenerationMultipartRequest.Load(0),
                new GenerationMultipartRequest.BeginAbort(1),
                new GenerationMultipartRequest.RecordAbort(1, UPLOAD));
    }

    private static byte[] bytes(String value) { return value.getBytes(StandardCharsets.UTF_8); }

    /** Records the existing synchronous owner calls, not a second state machine. */
    private static final class RecordingOwner implements GenerationMultipartControl {
        private final List<GenerationMultipartRequest<?>> operations = new ArrayList<>();
        private final State state = new State(DRAFT, TARGET, MultipartPhase.RESERVED, Optional.empty(),
                0, Optional.empty(), Optional.empty());

        private State record(GenerationMultipartRequest<State> request) {
            operations.add(request);
            return state;
        }

        @Override
        public State reserve(Draft draft, String target) {
            return record(new GenerationMultipartRequest.Reserve(draft, target));
        }

        @Override
        public State load(int ordinal) {
            return record(new GenerationMultipartRequest.Load(ordinal));
        }

        @Override
        public State beginInitiation(int ordinal) {
            return record(new GenerationMultipartRequest.BeginInitiation(ordinal));
        }

        @Override
        public State recordUpload(int ordinal, String uploadId) {
            return record(new GenerationMultipartRequest.RecordUpload(ordinal, uploadId));
        }

        @Override
        public State beginPart(int ordinal, int part) {
            return record(new GenerationMultipartRequest.BeginPart(ordinal, part));
        }

        @Override
        public State recordPart(int ordinal, String uploadId, Part part) {
            return record(new GenerationMultipartRequest.RecordPart(ordinal, uploadId, part));
        }

        @Override
        public List<Part> partsAfter(int ordinal, int afterPart) {
            operations.add(new GenerationMultipartRequest.PartsAfter(ordinal, afterPart));
            return List.of(PART);
        }

        @Override
        public State beginCompletion(int ordinal) {
            return record(new GenerationMultipartRequest.BeginCompletion(ordinal));
        }

        @Override
        public State recordCompletion(int ordinal, String uploadId, Completion completion) {
            return record(new GenerationMultipartRequest.RecordCompletion(ordinal, uploadId, completion));
        }

        @Override
        public State recordVerified(int ordinal, MeasuredReadback observed) {
            return record(new GenerationMultipartRequest.RecordVerified(ordinal, observed));
        }

        @Override
        public State beginAbort(int ordinal) {
            return record(new GenerationMultipartRequest.BeginAbort(ordinal));
        }

        @Override
        public State recordAbort(int ordinal, String uploadId) {
            return record(new GenerationMultipartRequest.RecordAbort(ordinal, uploadId));
        }
    }
}
